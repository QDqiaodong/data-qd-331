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
