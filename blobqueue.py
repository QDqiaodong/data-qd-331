"""Queue metadata in SQLite and large message bodies in payload stores.

Baseline (local) mode
---------------------
``Mailbox(path, blobs)`` puts payload bytes in a dedicated local file and
stores the file identity, size and checksum in a durable SQLite message
reference.  ``next`` resolves the oldest reference and checks the complete
payload.  Missing or altered payloads fail with the affected message number
and leave the queue unchanged.  ``acknowledge`` removes a reference, and
``collect`` removes unused finalized payload files, including files left by an
interrupted metadata write.

Remote mode
-----------
``Mailbox(path, blobs, payload_url="http://127.0.0.1:PORT")`` additionally
speaks the independent ``blobservice`` HTTP protocol.  Keyed submissions use
``submit(body, request_id=...)`` where ``request_id`` is 1-64 ASCII
alphanumeric characters.  The request key is bound once to the payload length
and SHA-256; the deterministic blob key is the first 32 lowercase hex
characters of ``SHA-256("blobqueue/request-key-v1/" + request_id)`` plus
``.blob`` (the same 32-hex namespace as the local ``uuid4().hex`` files).  A successful submission always returns the
original message id, even after that message was acknowledged or while the
payload service is offline.

All metadata transactions are short: no SQLite lock is held while waiting on
remote I/O, so other processes can read and write metadata meanwhile.
"""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

MAX_BODY = 16 * 1024 * 1024

# 32 lowercase hex characters followed by ".blob" (uuid4 hex namespace).
BLOB_NAME_RE = re.compile(r"^[0-9a-f]{32}\.blob$")
# Caller-supplied request keys: 1-64 ASCII letters/digits.
REQUEST_KEY_RE = re.compile(r"^[A-Za-z0-9]{1,64}$")

# Delivery pool limits (see DeliveryPool).
DELIVERY_WORKER_RE = REQUEST_KEY_RE
DELIVERY_TTL_MIN = 1
DELIVERY_TTL_MAX = 3600
# Fixed chunk size for streaming payload verification/delivery so a 16 MiB
# body never becomes one Python allocation.
DELIVERY_CHUNK_SIZE = 64 * 1024
# The delivery directory namespace is sized like the payload store: at most
# 100 000 delivered message files per library.
MAX_DELIVERIES = 100_000

_REQUEST_BINDING_PREFIX = "blobqueue/request-key-v1/"


class UnreadablePayload(OSError):
    """The queue head is referenced but its bytes are missing/corrupt/offline."""

    def __init__(self, message_id):
        super().__init__(message_id)
        self.message_id = message_id


def request_blob_key(request_id: str) -> str:
    """Map a validated request key to its 32-hex ``.blob`` service key."""
    digest = hashlib.sha256(_REQUEST_BINDING_PREFIX.encode("ascii") + request_id.encode("ascii"))
    return digest.hexdigest()[:32] + ".blob"


def validate_request_id(request_id) -> str:
    if not isinstance(request_id, str) or not REQUEST_KEY_RE.fullmatch(request_id):
        raise ValueError("request_id must be 1-64 ASCII alphanumeric characters")
    return request_id


def _proc_starttime(pid: int):
    """Return the process start time in clock ticks from /proc, or None."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as handle:
            data = handle.read().decode("ascii", "replace")
    except OSError:
        return None
    close_paren = data.rfind(")")
    if close_paren < 0:
        return None
    # After "comm" (which may contain spaces/parens) the remainder starts at
    # field 3 (state).  starttime is field 22 -> index 19 in the remainder.
    fields = data[close_paren + 2:].split(" ")
    try:
        return fields[19]
    except IndexError:
        return None


def _owner_alive(pid: int, starttime) -> bool:
    """True if the owner process still exists (identity-checked via start time)."""
    if starttime is not None:
        current = _proc_starttime(pid)
        if current is None:
            return False
        return current == str(starttime)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


class Mailbox:
    def __init__(self, path, blobs, payload_url=None):
        self.path = path
        self.blobs = Path(blobs)
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.payload_url = payload_url.rstrip("/") if payload_url else None
        # Never route loopback service traffic through ambient HTTP proxies.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with self._write_tx() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS messages ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "file TEXT UNIQUE NOT NULL, size INTEGER NOT NULL, "
                "digest BLOB NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS requests ("
                "request_key TEXT PRIMARY KEY, "
                "blob_key TEXT UNIQUE NOT NULL, "
                "size INTEGER NOT NULL, "
                "digest BLOB NOT NULL, "
                "message_id INTEGER, "
                "transport TEXT NOT NULL DEFAULT 'local', "
                "pid INTEGER NOT NULL, "
                "starttime TEXT, "
                "created_at REAL NOT NULL, "
                "updated_at REAL NOT NULL)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_requests_message "
                "ON requests(message_id)"
            )

    # ------------------------------------------------------------ metadata I/O

    @contextmanager
    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def _write_tx(self):
        # A single immediate write transaction per short critical section.
        # Never hold this open across payload I/O.
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _head_row(self):
        with self._connect() as db:
            row = db.execute(
                "SELECT id,file,size,digest FROM messages ORDER BY id LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            return (
                int(row["id"]),
                row["file"],
                int(row["size"]),
                bytes(row["digest"]),
            )

    def _head_id(self):
        with self._connect() as db:
            row = db.execute("SELECT id FROM messages ORDER BY id LIMIT 1").fetchone()
            return None if row is None else int(row["id"])

    def _binding_for_blob(self, blob_key: str):
        with self._connect() as db:
            return db.execute(
                "SELECT transport, message_id FROM requests WHERE blob_key=?",
                (blob_key,),
            ).fetchone()

    # ------------------------------------------------------------- HTTP client

    def _http_open(self, method: str, key: str, body: bytes | None = None):
        url = f"{self.payload_url}/blobs/{urllib.parse.quote(key, safe='')}"
        headers = {}
        data = None
        if body is not None:
            data = body
            headers["Content-Type"] = "application/octet-stream"
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        # No timeout: a test/proxy may deliberately hold a receipt open until
        # the scenario releases it; the caller controls process lifetime.
        return self._opener.open(request, timeout=None)

    def _http_put(self, key: str, body: bytes) -> None:
        try:
            with self._http_open("PUT", key, body) as response:
                status = getattr(response, "status", None) or response.getcode()
                response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 409:
                raise ValueError(
                    f"blob key {key} is already bound to different content"
                ) from exc
            raise OSError(f"PUT /blobs/{key} failed with HTTP {exc.code}") from exc
        except OSError as exc:
            raise OSError(
                f"upload to {self.payload_url}/blobs/{key} failed: {exc}"
            ) from exc
        if status not in (200, 204):
            raise OSError(f"PUT /blobs/{key} returned unexpected status {status}")

    def _http_get(self, key: str) -> bytes:
        try:
            with self._http_open("GET", key) as response:
                status = getattr(response, "status", None) or response.getcode()
                if status != 200:
                    raise OSError(f"GET /blobs/{key} returned HTTP {status}")
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise FileNotFoundError(f"blob {key} is missing") from exc
            raise OSError(f"GET /blobs/{key} failed with HTTP {exc.code}") from exc
        except OSError as exc:
            raise OSError(f"download of {key} failed: {exc}") from exc

    def _http_list_blobs(self):
        try:
            with self._opener.open(f"{self.payload_url}/blobs", timeout=None) as response:
                raw = response.read()
        except OSError as exc:
            raise OSError(f"GET {self.payload_url}/blobs failed: {exc}") from exc
        try:
            keys = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise OSError("payload service returned an invalid /blobs manifest") from exc
        if not isinstance(keys, list) or not all(
            isinstance(key, str) and BLOB_NAME_RE.fullmatch(key) for key in keys
        ):
            raise OSError("payload service returned an invalid /blobs manifest")
        return keys

    def _http_delete(self, key: str) -> bool:
        """Delete a remote key.  Returns True when this call deleted it."""
        try:
            with self._http_open("DELETE", key) as response:
                response.read()
            return True
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return False
            raise OSError(f"DELETE /blobs/{key} failed with HTTP {exc.code}") from exc
        except OSError as exc:
            raise OSError(f"delete of {key} failed: {exc}") from exc

    # ------------------------------------------------------------ local store

    def _read_local(self, filename: str, size: int) -> bytes:
        with (self.blobs / filename).open("rb") as stream:
            # Read one byte beyond the declared size so an over-long file is
            # rejected by the length comparison, exactly like the baseline.
            return stream.read(size + 1)

    @contextmanager
    def open_payload(self, message_id):
        """Open a message payload as a chunked binary stream.

        Unlike :meth:`next`, the body is never buffered whole: callers read
        fixed-size chunks and verify length/SHA-256 incrementally, which
        keeps Python allocation peaks bounded for the 16 MiB limit.  The
        stream is either the local blob file or the remote HTTP response.
        Opening/reading failures surface as ``OSError`` (including
        ``urllib.error.HTTPError`` and connection refusals).
        """
        with self._connect() as db:
            row = db.execute(
                "SELECT file FROM messages WHERE id=?", (message_id,)
            ).fetchone()
        if row is None:
            raise KeyError(message_id)
        filename = row["file"]
        binding = self._binding_for_blob(filename)
        if binding is not None and binding["transport"] == "http" and self.payload_url:
            stream = self._http_open("GET", filename)
        else:
            # Legacy local rows and keyed-local bindings live here.
            stream = (self.blobs / filename).open("rb")
        try:
            yield stream
        finally:
            stream.close()

    def _local_store_atomic(self, blob_key: str, body: bytes) -> None:
        target = self.blobs / blob_key
        staged = None
        try:
            with NamedTemporaryFile(
                dir=self.blobs, prefix=".upload-", suffix=".part", delete=False
            ) as output:
                staged = Path(output.name)
                output.write(body)
                output.flush()
                os.fsync(output.fileno())
            os.replace(staged, target)
            staged = None
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)
        # Readability confirmation before publishing.
        data = self._read_local(blob_key, len(body))
        if len(data) != len(body) or hashlib.sha256(data).digest() != hashlib.sha256(body).digest():
            raise OSError(f"local payload {blob_key} failed readback verification")

    # ---------------------------------------------------------------- submit

    def submit(self, body, request_id=None):
        """Enqueue a payload.

        With no ``request_id`` this is the legacy local-only submission used
        by old callers and old libraries (random ``<uuid4>.blob`` file).
        With a ``request_id`` the keyed idempotent protocol is used; when
        ``payload_url`` is configured the bytes go to the HTTP service,
        otherwise they are stored in the local blob directory under the
        deterministic key.
        """
        if request_id is None:
            return self._submit_local_legacy(body)
        key = validate_request_id(request_id)
        if not isinstance(body, bytes) or len(body) > MAX_BODY:
            raise ValueError("expected bytes within the payload limit")
        digest = hashlib.sha256(body).digest()
        size = len(body)
        blob_key = request_blob_key(key)
        transport = "http" if self.payload_url is not None else "local"
        return self._submit_keyed(key, blob_key, size, digest, body, transport)

    def _submit_local_legacy(self, body):
        if not isinstance(body, bytes) or len(body) > MAX_BODY:
            raise ValueError("expected bytes within the payload limit")
        filename = uuid.uuid4().hex + ".blob"
        target = self.blobs / filename
        staged = None
        try:
            with NamedTemporaryFile(
                dir=self.blobs, prefix=".incoming-", delete=False
            ) as output:
                staged = Path(output.name)
                output.write(body)
                output.flush()
                os.fsync(output.fileno())
            with self._write_tx() as db:
                # The hard link is created inside the metadata transaction so a
                # failed insert still leaves exactly one finalized blob for
                # collect() to reclaim (baseline behavior).
                os.link(staged, target)
                result = db.execute(
                    "INSERT INTO messages (file,size,digest) VALUES (?,?,?)",
                    (filename, len(body), hashlib.sha256(body).digest()),
                ).lastrowid
            return int(result)
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)

    def _submit_keyed(self, key, blob_key, size, digest, body, transport):
        now = time.time()
        owner_pid = os.getpid()
        starttime = _proc_starttime(owner_pid)

        # First binding: persist (key -> size, sha256, owner) BEFORE any I/O.
        # A committed binding is what makes reopen retries and same-key
        # different-content detection work across processes and crashes.
        with self._write_tx() as db:
            db.execute(
                "INSERT OR IGNORE INTO requests ("
                "request_key, blob_key, size, digest, message_id, "
                "transport, pid, starttime, created_at, updated_at) "
                "VALUES (?,?,?,?,NULL,?,?,?,?,?)",
                (key, blob_key, size, digest, transport, owner_pid, starttime, now, now),
            )
            row = db.execute(
                "SELECT size, digest, message_id FROM requests WHERE request_key=?",
                (key,),
            ).fetchone()
            if row is None:  # pragma: no cover - defensive
                raise sqlite3.IntegrityError("request binding missing after insert")
            if int(row["size"]) != size or bytes(row["digest"]) != digest:
                raise ValueError(
                    f"request key {key!r} is already bound to different content"
                )
            if row["message_id"] is not None:
                # Published previously: the original id is authoritative even
                # after acknowledge() deleted the message row, and we must not
                # contact the payload service in this state.
                return int(row["message_id"])
            # Pending first run or a resuming retry: claim ownership.
            db.execute(
                "UPDATE requests SET pid=?, starttime=?, transport=?, updated_at=? "
                "WHERE request_key=? AND message_id IS NULL",
                (owner_pid, starttime, transport, now, key),
            )

        # Payload I/O happens with no metadata transaction held.
        if transport == "http":
            self._http_put(blob_key, body)
            # Publish only after the successful PUT receipt AND a readable,
            # checksum-verified copy of the payload.
            verified = self._http_get(blob_key)
            if len(verified) != size or hashlib.sha256(verified).digest() != digest:
                raise OSError(
                    f"uploaded payload {blob_key} failed readback verification"
                )
        else:
            self._local_store_atomic(blob_key, body)

        # Publish exactly once.  The immediate transaction serializes
        # concurrent same-key runners; the messages.file UNIQUE constraint is
        # the backstop.
        try:
            with self._write_tx() as db:
                row = db.execute(
                    "SELECT message_id FROM requests WHERE request_key=?", (key,)
                ).fetchone()
                if row is not None and row["message_id"] is not None:
                    return int(row["message_id"])
                cursor = db.execute(
                    "INSERT INTO messages (file,size,digest) VALUES (?,?,?)",
                    (blob_key, size, digest),
                )
                message_id = int(cursor.lastrowid)
                db.execute(
                    "UPDATE requests SET message_id=?, updated_at=? "
                    "WHERE request_key=? AND message_id IS NULL",
                    (message_id, time.time(), key),
                )
            return message_id
        except sqlite3.IntegrityError:
            with self._connect() as db:
                row = db.execute(
                    "SELECT message_id FROM requests WHERE request_key=?", (key,)
                ).fetchone()
            if row is not None and row["message_id"] is not None:
                return int(row["message_id"])
            raise

    # ------------------------------------------------------------------- read

    def next(self):
        """Return ``(id, bytes)`` for the oldest live message, or ``None``.

        Validates head size and SHA-256.  If the head is acknowledged by
        another process while payload I/O is in flight, the metadata is
        re-judged and the new head is delivered instead of the stale message.
        """
        while True:
            head = self._head_row()
            if head is None:
                return None
            message_id, filename, size, digest = head
            binding = self._binding_for_blob(filename)
            try:
                if binding is not None and binding["transport"] == "http" and self.payload_url:
                    data = self._http_get(filename)
                else:
                    # Legacy local rows and keyed-local bindings live here.
                    data = self._read_local(filename, size)
            except OSError as error:
                raise UnreadablePayload(message_id) from error

            if len(data) != size or hashlib.sha256(data).digest() != digest:
                raise UnreadablePayload(message_id)

            # Re-judge against current metadata: the fetched head may have
            # been acknowledged (and collected) during the remote read.
            if self._head_id() != message_id:
                continue
            return message_id, data

    def acknowledge(self, message):
        """Delete a queue reference.  Metadata-only; works while offline."""
        with self._write_tx() as db:
            result = db.execute(
                "DELETE FROM messages WHERE id=?", (message,)
            ).rowcount
        return bool(result)

    # --------------------------------------------------------------- collect

    def collect(self):
        """Reclaim unreferenced finalized local and remote payloads.

        Returns the sorted tuple of keys actually deleted.  Published payloads
        (rows in ``messages``) are never touched, and a key with a durable
        pending binding whose owner process is still alive is protected so an
        overlapping upload can still publish.  Orphaned bindings from killed
        producers are reclaimed.  Remote failures raise OSError and the call
        is safely rerunnable.
        """
        with self._connect() as db:
            active = {row[0] for row in db.execute("SELECT file FROM messages")}
            bindings = db.execute(
                "SELECT blob_key, message_id, pid, starttime FROM requests"
            ).fetchall()

        protected = set()
        for binding in bindings:
            if binding["message_id"] is None and _owner_alive(
                int(binding["pid"]), binding["starttime"]
            ):
                protected.add(binding["blob_key"])

        removed = []

        # Local finalized blobs (legacy submissions, keyed-local submissions,
        # and - when the service directory is this same directory - remote
        # service files).
        for path in sorted(self.blobs.glob("*.blob")):
            name = path.name
            if not BLOB_NAME_RE.fullmatch(name):
                continue
            if name in active or name in protected:
                continue
            try:
                path.unlink()
            except FileNotFoundError:
                continue
            removed.append(name)

        # Remote service directory.
        if self.payload_url is not None:
            for key in sorted(self._http_list_blobs()):
                if key in active or key in protected:
                    continue
                if self._http_delete(key):
                    removed.append(key)

        return tuple(sorted(removed))


def _fsync_directory(directory: Path) -> None:
    """Best-effort durability barrier for a directory entry change."""
    try:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        fd = os.open(directory, flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class DeliveryPool:
    """Multi-process claim/delivery pool backed by one :class:`Mailbox`.

    Several downstream worker processes share one byte budget
    (``byte_limit``), one SQLite metadata database (``mailbox.path``), one
    exclusive delivery directory (``outdir``) and one integer clock
    (``clock``).  Every process that works the same library constructs a
    pool with the same arguments; claim ownership and remaining quota are
    durable in the shared database, so concurrency and reopen share state.

    Lifecycle per message::

        reserve(worker, ttl) -> (id, token, size) | None
        deliver(id, token, after_publish=...) -> Path(outdir/<id>.msg)

    A claim occupies ``size`` bytes of the budget while it is incomplete and
    unexpired (clock reaches ``claimed_at + ttl`` at which point the budget
    is released).  Expired claims whose result was never submitted can be
    re-assigned to another worker with a fresh token; the old token then
    loses authority.  Once the complete final file ``outdir/<id>.msg`` is
    visible the message is never dispatched again, even if the token has
    expired; the token that published it can finish confirmation after a
    restart without re-reading the payload.

    The pool never holds a metadata transaction while downloading the
    payload, streaming it to the staging file, or running
    ``after_publish``.
    """

    def __init__(self, mailbox: Mailbox, outdir, byte_limit: int, clock=None):
        if isinstance(byte_limit, bool) or not isinstance(byte_limit, int) or byte_limit <= 0:
            raise ValueError("byte_limit must be a positive integer number of bytes")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be a callable returning non-decreasing integer seconds")
        self.mailbox = mailbox
        self.outdir = Path(outdir)
        self.outdir.mkdir(parents=True, exist_ok=True)
        self.byte_limit = byte_limit
        # Default clock is Unix integer seconds.  Tests inject a callable that
        # reads a shared, same-source non-decreasing integer clock so several
        # processes can advance time together.
        self._clock = clock if clock is not None else (lambda: int(time.time()))
        with mailbox._write_tx() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS delivery_claims ("
                "message_id INTEGER PRIMARY KEY REFERENCES messages(id), "
                "worker TEXT NOT NULL, "
                "token TEXT NOT NULL UNIQUE, "
                "claimed_at INTEGER NOT NULL, "
                "expires_at INTEGER NOT NULL, "
                # 'active'  : claimed, payload delivery not yet published
                # 'published': outdir/<id>.msg is visible, confirmation pending
                "state TEXT NOT NULL, "
                "final_name TEXT, "
                "published_at INTEGER, "
                "updated_at INTEGER NOT NULL)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_delivery_claims_worker "
                "ON delivery_claims(worker)"
            )

    # ------------------------------------------------------------- clock/state

    def _now(self) -> int:
        return int(self._clock())

    def _load_delivery(self, message_id: int):
        with self.mailbox._connect() as db:
            message = db.execute(
                "SELECT id,file,size,digest FROM messages WHERE id=?",
                (message_id,),
            ).fetchone()
            claim = db.execute(
                "SELECT message_id,worker,token,claimed_at,expires_at,state,"
                "final_name,published_at FROM delivery_claims WHERE message_id=?",
                (message_id,),
            ).fetchone()
        return message, claim

    # ---------------------------------------------------------------- reserve

    def reserve(self, worker, ttl):
        """Claim the smallest eligible message that fits the remaining budget.

        Only judges claim state and sizes; the message body is never read.
        Returns ``(id, token, size)`` or ``None`` when no message can be
        claimed (including when ``worker`` already holds a valid claim).
        """
        if not isinstance(worker, str) or not DELIVERY_WORKER_RE.fullmatch(worker):
            raise ValueError("worker must be 1-64 ASCII alphanumeric characters")
        if isinstance(ttl, bool) or not isinstance(ttl, int) or not (
            DELIVERY_TTL_MIN <= ttl <= DELIVERY_TTL_MAX
        ):
            raise ValueError("ttl must be an integer in [1, 3600] seconds")

        now = self._now()
        token = uuid.uuid4().hex

        with self.mailbox._write_tx() as db:
            # Each worker may hold at most one valid (active, unexpired) claim.
            held = db.execute(
                "SELECT message_id FROM delivery_claims "
                "WHERE worker=? AND state='active' AND expires_at > ?",
                (worker, now),
            ).fetchone()
            if held is not None:
                return None

            # Bytes occupied by incomplete claims: live unexpired claims and
            # deliveries whose final file is visible but not yet confirmed.
            used_row = db.execute(
                "SELECT COALESCE(SUM(m.size), 0) AS used "
                "FROM delivery_claims AS c "
                "JOIN messages AS m ON m.id = c.message_id "
                "WHERE c.state='published' "
                "   OR (c.state='active' AND c.expires_at > ?)",
                (now,),
            ).fetchone()
            remaining = self.byte_limit - int(used_row["used"])
            if remaining <= 0:
                return None

            # Smallest id that (a) fits the remaining budget - oversized
            # messages are skipped - and (b) is not held by a live claim or
            # already published.  Expired claims are eligible again and are
            # replaced below with a fresh token.
            candidate = db.execute(
                "SELECT m.id AS id, m.size AS size FROM messages AS m "
                "WHERE m.size <= ? "
                "  AND NOT EXISTS ("
                "      SELECT 1 FROM delivery_claims AS c "
                "      WHERE c.message_id = m.id "
                "        AND (c.state='published' "
                "             OR (c.state='active' AND c.expires_at > ?))"
                "  ) "
                "ORDER BY m.id ASC LIMIT 1",
                (remaining, now),
            ).fetchone()
            if candidate is None:
                return None

            message_id = int(candidate["id"])
            size = int(candidate["size"])
            expires_at = now + ttl
            db.execute(
                "INSERT INTO delivery_claims ("
                "message_id,worker,token,claimed_at,expires_at,state,"
                "final_name,published_at,updated_at) "
                "VALUES (?,?,?,?,?,'active',NULL,NULL,?) "
                "ON CONFLICT(message_id) DO UPDATE SET "
                "worker=excluded.worker, "
                "token=excluded.token, "
                "claimed_at=excluded.claimed_at, "
                "expires_at=excluded.expires_at, "
                "state='active', final_name=NULL, published_at=NULL, "
                "updated_at=excluded.updated_at",
                (message_id, worker, token, now, expires_at, now),
            )
            return message_id, token, size

    # ---------------------------------------------------------------- deliver

    def deliver(self, id, token, after_publish=None):
        """Deliver a claimed payload to ``outdir/<id>.msg`` and confirm it.

        The body is streamed and verified (length + SHA-256) before the final
        file is atomically published.  Only the current, unexpired token can
        make the first publication; a stale/mismatched/expired token returns
        ``None``.  Payload problems raise :class:`UnreadablePayload` with the
        message preserved and no final file.  A token that already published
        the file (possibly in a process that died in ``after_publish``) is
        accepted after reopen: the same path is returned and confirmation is
        completed without reading the payload or running the callback again.
        """
        try:
            message_id = int(id)
        except (TypeError, ValueError):
            return None
        if not isinstance(token, str):
            return None

        message, claim = self._load_delivery(message_id)
        if claim is None or claim["token"] != token:
            return None

        final_path = self.outdir / f"{message_id}.msg"

        # Already published (or a crash left the complete final name): finish
        # confirmation idempotently.  Never re-read the payload and never run
        # the publication callback a second time.
        if claim["state"] == "published" or final_path.exists() or message is None:
            return self._complete_published(message_id, token, final_path)

        if self._now() >= int(claim["expires_at"]):
            return None

        size = int(message["size"])
        expected_digest = bytes(message["digest"])
        staged = self.outdir / (
            f".delivery-{message_id}-{os.getpid()}-{uuid.uuid4().hex[:16]}.part"
        )

        # Stream the payload into a hidden staging file with bounded buffers;
        # no metadata transaction is held here, so other processes may
        # reserve in parallel and the (possibly stuck) download does not
        # block the pool database.
        try:
            verified = self._stream_verify(
                message_id, staged, size, expected_digest
            )
        except (OSError, http.client.HTTPException) as exc:
            staged.unlink(missing_ok=True)
            raise UnreadablePayload(message_id) from exc

        if not verified:
            staged.unlink(missing_ok=True)
            raise UnreadablePayload(message_id)

        published_at = self._now()
        try:
            # Short serialization section: re-check the token fence and the
            # expiry against current metadata, then create the final name
            # exactly once (hard link gives O_EXCL semantics and atomic
            # appearance of an already-complete file) and durably mark the
            # claim published.  The SQLite write lock serializes this with
            # reserve()'s claim reassignment.
            with self.mailbox._write_tx() as db:
                current = db.execute(
                    "SELECT token,state,expires_at FROM delivery_claims "
                    "WHERE message_id=?",
                    (message_id,),
                ).fetchone()
                live_message = db.execute(
                    "SELECT id FROM messages WHERE id=?", (message_id,)
                ).fetchone()
                if (
                    live_message is None
                    or current is None
                    or current["token"] != token
                    or current["state"] != "active"
                    or self._now() >= int(current["expires_at"])
                ):
                    return None
                # Fails with FileExistsError if <id>.msg is already present;
                # the final file is never overwritten.
                os.link(staged, final_path)
                _fsync_directory(self.outdir)
                db.execute(
                    "UPDATE delivery_claims SET state='published', "
                    "final_name=?, published_at=?, updated_at=? "
                    "WHERE message_id=?",
                    (final_path.name, published_at, published_at, message_id),
                )
        except FileExistsError:
            # An earlier/parallel publication already owns the final name.
            return self._complete_published(message_id, token, final_path)
        finally:
            # The hard link keeps the bytes under final_path; the staging name
            # is always removed (best effort).
            try:
                staged.unlink(missing_ok=True)
            except OSError:
                pass

        # The final file is now visible and durable.  The callback runs before
        # confirmation; if it kills the process or raises, the published row
        # and file remain for restart recovery.
        if after_publish is not None:
            after_publish(final_path)

        self._confirm(message_id, token)
        return final_path

    def _stream_verify(self, message_id, staged: Path, size: int, expected_digest: bytes) -> bool:
        """Stream one payload to ``staged`` while checking length/SHA-256."""
        digest = hashlib.sha256()
        total = 0
        with self.mailbox.open_payload(message_id) as stream, open(staged, "wb") as output:
            while True:
                chunk = stream.read(DELIVERY_CHUNK_SIZE)
                if not chunk:
                    break
                total += len(chunk)
                if total > size:
                    # Declared size exceeded: reject without buffering the body.
                    return False
                digest.update(chunk)
                output.write(chunk)
            output.flush()
            os.fsync(output.fileno())
        return total == size and digest.digest() == expected_digest

    def _confirm(self, message_id: int, token: str) -> None:
        """Delete the queue reference and retire the claim (metadata-only)."""
        self.mailbox.acknowledge(message_id)
        with self.mailbox._write_tx() as db:
            db.execute(
                "DELETE FROM delivery_claims WHERE message_id=? AND token=?",
                (message_id, token),
            )

    def _complete_published(self, message_id: int, token: str, final_path: Path):
        """Finish a publication whose final file is already visible."""
        if not final_path.is_file():
            return None
        # Confirmation works offline and never touches the payload service.
        self.mailbox.acknowledge(message_id)
        with self.mailbox._write_tx() as db:
            db.execute(
                "DELETE FROM delivery_claims WHERE message_id=? AND token=?",
                (message_id, token),
            )
        return final_path
