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

Verifiable range reads
----------------------
``Mailbox.index_payload(id)`` verifies the complete message against its row
length/SHA-256 and durably records one SHA-256 per aligned 64 KiB block; the
index survives reopening and is bound to the message identity.
``Mailbox.read_ranges(id, ranges)`` then re-reads the current (local or HTTP)
payload, verifies every touched block against the index and returns the
requested half-open fragments in call order.  Only touched blocks are fetched
over HTTP via one batched request; corruption outside the requested blocks
does not affect the result, while a bad/missing/offline touched block raises
``UnreadablePayload(id)``.  Unindexed reads raise ``PayloadNotIndexed``.  See
the methods and README for the full contract.

Disaster recovery
-----------------
``checkpoint(mailbox, archive, after_cut=None)`` takes one consistent metadata
cut of a live library (unacknowledged message ids/order/length/digest, the
highest allocated id, and every successful request-id binding including
acknowledged ones) and streams every cut payload into a self-contained archive
directory that appears atomically only after all bodies verify.  The optional
``after_cut`` hook runs after the cut and before the first body read; other
processes keep working meanwhile and cut payloads stay protected from
``collect`` even if acknowledged during the export.  ``restore(archive,
destination, receipts=None)`` rebuilds a local mailbox from such an archive,
optionally suppressing messages already present as matching downstream
``<id>.msg`` delivery receipts (mismatches raise ``InvalidReceipt``).  See the
module-level functions for the full contract.

Online quarantine and repair
----------------------------
``Mailbox.quarantine(id)`` takes a suspicious message out of normal
consumption without changing its id, FIFO position, request binding or range
index: ``next`` and :class:`DeliveryPool` skip it, an unfinished delivery
claim is revoked (its late ``deliver`` returns ``None`` and runs no callback),
while a complete ``<id>.msg`` already visible keeps its confirmation.  The
state is durable in the queue database and is current-library operating state,
not part of a checkpoint archive.  ``Mailbox.repair_payload(id, replicas,
before_install=None)`` cross-checks the message's stored 64 KiB block index
against 1-4 local mirror files, assembles the earliest trusted copy of every
block, verifies the whole-body length and SHA-256, and atomically replaces
the original local or HTTP payload before lifting the quarantine.  Mirrors may
be missing/truncated/corrupt; a block with no trusted copy raises
``UnreadablePayload``.  The hook runs after full candidate verification and
before the target is touched, so other processes keep working; an
acknowledgement during it returns ``False`` and the message never reappears.
A target I/O failure raises ``OSError`` and keeps the quarantine for a retry.

All metadata transactions are short: no SQLite lock is held while waiting on
remote I/O, so other processes can read and write metadata meanwhile.
"""
from __future__ import annotations

import ctypes
import errno
import hashlib
import http.client
import json
import os
import re
import shutil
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

# Hard library capacity: at most 100 000 live messages and 100 000 request
# keys, matching the payload service namespace limit.
MAX_MESSAGES = 100_000
MAX_REQUESTS = 100_000
# SQLite INTEGER is a signed 64-bit value; ids must stay below this ceiling.
SQLITE_MAX_INTEGER = (1 << 63) - 1

# 32 lowercase hex characters followed by ".blob" (uuid4 hex namespace).
BLOB_NAME_RE = re.compile(r"^[0-9a-f]{32}\.blob$")
# Caller-supplied request keys: 1-64 ASCII letters/digits.
REQUEST_KEY_RE = re.compile(r"^[A-Za-z0-9]{1,64}$")
# Delivery receipts are "<id>.msg" where id is a standard decimal positive
# integer (no sign, no leading zeros, no whitespace).
RECEIPT_NAME_RE = re.compile(r"^[1-9][0-9]*\.msg$")

# Online disaster-recovery archive format.
ARCHIVE_FORMAT = "blobqueue-archive-v1"
ARCHIVE_MANIFEST = "MANIFEST.json"
ARCHIVE_BLOB_DIR = "blobs"
ARCHIVE_TMP_PREFIX = ".archive-"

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

# Verifiable range reads.  Payloads are divided into aligned 64 KiB blocks
# numbered from zero (the final block is short when size is not a multiple).
# index_payload() records one SHA-256 per block only after the complete body
# has verified against the message row's length/digest; read_ranges() re-reads
# the current payload and checks every touched block against that durable
# index before returning any fragment.
RANGE_BLOCK_SIZE = 64 * 1024
RANGE_MIN_INTERVALS = 1
RANGE_MAX_INTERVALS = 16
RANGE_MAX_TOTAL_BYTES = 1024 * 1024
# At most 4096 messages that are both still queued and range-indexed.
MAX_INDEXED_MESSAGES = 4096
# Online payload repair (Mailbox.quarantine / Mailbox.repair_payload).
# One quarantined message takes 1-4 local mirror files whose aligned 64 KiB
# blocks are cross-checked against the message's durable range index; only
# blocks with at least one trusted copy are assembled.
QUARANTINE_MAX_REPLICAS = 4
# Local durable index format (the block-digest packing is private to the
# library; the HTTP batch protocol is negotiated with the upgraded service).
PAYLOAD_INDEX_FORMAT = "blobqueue-payload-index-v1"
# Private one-request batched block fetch served by blobservice:
# GET /blobs/<key>/blocks?indices=<comma-separated sorted block numbers>.
BLOCKS_HTTP_ROUTE_SUFFIX = "/blocks"
MAX_BLOCK_INDICES_PER_REQUEST = 4096

_REQUEST_BINDING_PREFIX = "blobqueue/request-key-v1/"

# Schema shared by a live Mailbox and by restore() when it builds a fresh
# destination library (delivery_claims is created lazily by DeliveryPool).
SCHEMA_STATEMENTS = (
    "CREATE TABLE IF NOT EXISTS messages ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, "
    "file TEXT UNIQUE NOT NULL, size INTEGER NOT NULL, "
    "digest BLOB NOT NULL)",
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
    "updated_at REAL NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_requests_message ON requests(message_id)",
    # One in-flight checkpoint/export per library.  The row is created at the
    # metadata cut and removed once the archive is published (or the export
    # fails); its protected blob keys make collect() keep every cut payload
    # even if it is acknowledged meanwhile.
    "CREATE TABLE IF NOT EXISTS checkpoint_exports ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, "
    "archive TEXT NOT NULL, stage TEXT NOT NULL, "
    "pid INTEGER NOT NULL, starttime TEXT, "
    "created_at REAL NOT NULL)",
    "CREATE TABLE IF NOT EXISTS checkpoint_protected ("
    "export_id INTEGER NOT NULL, blob_key TEXT NOT NULL, "
    "PRIMARY KEY (export_id, blob_key))",
    # On-demand verifiable range index.  One row per message id; the packed
    # ``blocks`` blob is the concatenation of the SHA-256 digests of the
    # aligned 64 KiB payload blocks.  A row is inserted/replaced only after a
    # complete body verification, so a failed (re)build leaves the previous
    # row - if any - intact.  The row is durable in the queue database and
    # therefore survives reopening the library.
    "CREATE TABLE IF NOT EXISTS payload_indexes ("
    "message_id INTEGER PRIMARY KEY, "
    "format TEXT NOT NULL, "
    "block_size INTEGER NOT NULL, "
    "size INTEGER NOT NULL, "
    "digest BLOB NOT NULL, "
    "block_count INTEGER NOT NULL, "
    "blocks BLOB NOT NULL, "
    "created_at REAL NOT NULL, "
    "updated_at REAL NOT NULL)",
    # Operational quarantine state of the current library (not part of the
    # disaster-recovery archive): a quarantined message stays in FIFO metadata
    # but is skipped by next()/DeliveryPool.reserve() until a verified repair
    # installs a complete new body.  The row survives reopening and is shared
    # by every process using this database.
    "CREATE TABLE IF NOT EXISTS quarantined_messages ("
    "message_id INTEGER PRIMARY KEY, "
    "quarantined_at REAL NOT NULL)",
)


class UnreadablePayload(OSError):
    """The queue head is referenced but its bytes are missing/corrupt/offline."""

    def __init__(self, message_id):
        super().__init__(message_id)
        self.message_id = message_id


class PayloadNotIndexed(LookupError):
    """A message has no usable verifiable range index.

    Raised by :meth:`Mailbox.read_ranges` when ``index_payload`` has never
    succeeded for the message (a failed first build leaves it unindexed) or
    the durable index does not match the current message identity.  Subclass
    of :class:`LookupError`.
    """

    def __init__(self, message_id):
        super().__init__(message_id)
        self.message_id = message_id


class InvalidReceipt(ValueError):
    """A delivery receipt exists for an archived message but does not match it.

    Subclass of :class:`ValueError`.  Carries the affected message id so an
    operator can repair the downstream delivery directory; the payload is
    never silently skipped nor re-enqueued.
    """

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


def _iter_aligned_blocks(stream, block_size: int = RANGE_BLOCK_SIZE):
    """Yield fixed-size aligned blocks from a binary stream.

    Reads are issued at ``block_size`` granularity but short reads are
    accumulated so yielded blocks always start at offsets 0, block_size,
    2*block_size, ...; the final yield is the short last block (or nothing
    for an empty payload).
    """
    pending = b""
    while True:
        chunk = stream.read(block_size - len(pending)) if pending else stream.read(block_size)
        if not chunk:
            break
        pending += chunk
        while len(pending) >= block_size:
            yield pending[:block_size]
            pending = pending[block_size:]
    if pending:
        yield pending


def _slice_blocks(blocks: dict, start: int, end: int, block_size: int) -> bytes:
    """Assemble one half-open ``[start, end)`` fragment from verified blocks."""
    pieces = []
    position = start
    while position < end:
        block_index = position // block_size
        block_start = block_index * block_size
        offset = position - block_start
        take = min(end - position, block_size - offset)
        pieces.append(blocks[block_index][offset:offset + take])
        position += take
    return b"".join(pieces)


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
            for statement in SCHEMA_STATEMENTS:
                db.execute(statement)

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
                "SELECT id,file,size,digest FROM messages "
                "WHERE id NOT IN (SELECT message_id FROM quarantined_messages) "
                "ORDER BY id LIMIT 1"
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
            row = db.execute(
                "SELECT id FROM messages "
                "WHERE id NOT IN (SELECT message_id FROM quarantined_messages) "
                "ORDER BY id LIMIT 1"
            ).fetchone()
            return None if row is None else int(row["id"])

    def _quarantine_snapshot(self, message_id):
        """Return a consistency snapshot for one quarantine/repair attempt.

        ``(row_exists, quarantined, reference_or_None)``.  Repairs compare the
        reference against a snapshot taken before any mirror/target I/O so a
        concurrent acknowledge can never resurrect an acknowledged message.
        """
        with self._connect() as db:
            row = db.execute(
                "SELECT id,file,size,digest FROM messages WHERE id=?",
                (message_id,),
            ).fetchone()
            quarantined = db.execute(
                "SELECT 1 FROM quarantined_messages WHERE message_id=?",
                (message_id,),
            ).fetchone() is not None
        if row is None:
            return False, quarantined, None
        reference = (
            int(row["id"]),
            row["file"],
            int(row["size"]),
            bytes(row["digest"]),
        )
        return True, quarantined, reference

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
            # been acknowledged and/or quarantined during the remote read,
            # in which case we judge the new current head instead.
            if self._head_id() != message_id:
                continue
            return message_id, data

    # ------------------------------------------------------- verifiable ranges

    def _message_reference(self, message_id):
        """Return ``(id, file, size, digest)`` for one message or None."""
        with self._connect() as db:
            row = db.execute(
                "SELECT id,file,size,digest FROM messages WHERE id=?",
                (message_id,),
            ).fetchone()
        if row is None:
            return None
        return (
            int(row["id"]),
            row["file"],
            int(row["size"]),
            bytes(row["digest"]),
        )

    def _payload_index_row(self, message_id):
        with self._connect() as db:
            return db.execute(
                "SELECT message_id,format,block_size,size,digest,"
                "block_count,blocks,created_at,updated_at "
                "FROM payload_indexes WHERE message_id=?",
                (message_id,),
            ).fetchone()

    def _indexed_pending_count(self) -> int:
        """Number of durable indexes whose message is still queued."""
        with self._connect() as db:
            row = db.execute(
                "SELECT COUNT(*) AS n FROM payload_indexes AS i "
                "JOIN messages AS m ON m.id = i.message_id"
            ).fetchone()
        return int(row["n"])

    def index_payload(self, id):
        """Build (or rebuild) the verifiable block index for one message.

        The message row's length and SHA-256 are authoritative: the complete
        current payload is streamed in aligned 64 KiB blocks and every block
        digest is recorded only after the whole body has verified.  On
        success the durable index is atomically published and the method
        returns ``None``; the index stays usable after reopening the database.

        A missing message raises ``KeyError(id)``.  A present message whose
        complete body cannot be verified (missing, altered, truncated or the
        service is offline) raises :class:`UnreadablePayload(id)`.  A failed
        first build leaves the message unindexed; a failed rebuild leaves the
        previous index untouched.  At most ``MAX_INDEXED_MESSAGES`` queued
        messages may be indexed at once.
        """
        reference = self._message_reference(id)
        if reference is None:
            raise KeyError(id)
        message_id, filename, size, expected_digest = reference

        previous = self._payload_index_row(message_id)
        if previous is None and self._indexed_pending_count() >= MAX_INDEXED_MESSAGES:
            raise ValueError(
                f"at most {MAX_INDEXED_MESSAGES} pending messages may have "
                "a payload range index"
            )

        block_digests = []
        overall = hashlib.sha256()
        total = 0
        try:
            with self.open_payload(message_id) as stream:
                for block in _iter_aligned_blocks(stream, RANGE_BLOCK_SIZE):
                    block_digests.append(hashlib.sha256(block).digest())
                    overall.update(block)
                    total += len(block)
        except (OSError, http.client.HTTPException) as error:
            raise UnreadablePayload(message_id) from error

        expected_block_count = (size + RANGE_BLOCK_SIZE - 1) // RANGE_BLOCK_SIZE
        if (
            total != size
            or overall.digest() != expected_digest
            or len(block_digests) != expected_block_count
        ):
            raise UnreadablePayload(message_id)

        packed = b"".join(block_digests)
        now = time.time()
        with self._write_tx() as db:
            # Authoritative capacity check inside the serialization
            # transaction; the earlier check only avoids a full body read at
            # the cap in the single-process caller.
            if previous is None:
                live_indexes = db.execute(
                    "SELECT COUNT(*) AS n FROM payload_indexes AS i "
                    "JOIN messages AS m ON m.id = i.message_id"
                ).fetchone()["n"]
                if int(live_indexes) >= MAX_INDEXED_MESSAGES:
                    raise ValueError(
                        f"at most {MAX_INDEXED_MESSAGES} pending messages may "
                        "have a payload range index"
                    )
            # Upsert only after full verification, so a failed rebuild can
            # never overwrite the old index.
            db.execute(
                "INSERT INTO payload_indexes ("
                "message_id,format,block_size,size,digest,block_count,blocks,"
                "created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(message_id) DO UPDATE SET "
                "format=excluded.format, block_size=excluded.block_size, "
                "size=excluded.size, digest=excluded.digest, "
                "block_count=excluded.block_count, blocks=excluded.blocks, "
                "updated_at=excluded.updated_at",
                (
                    message_id,
                    PAYLOAD_INDEX_FORMAT,
                    RANGE_BLOCK_SIZE,
                    size,
                    expected_digest,
                    expected_block_count,
                    packed,
                    now,
                    now if previous is None else float(previous["created_at"]),
                ),
            )
        return None

    @staticmethod
    def _validate_ranges(ranges, size: int):
        """Validate 1-16 half-open intervals against the message size.

        Returns the parsed ``(start, end)`` list in call order.  Every rule
        violation raises :class:`ValueError`.
        """
        if isinstance(ranges, (str, bytes, bytearray)):
            raise ValueError("ranges must be 1-16 (start, end) pairs")
        try:
            raw_ranges = list(ranges)
        except TypeError as exc:
            raise ValueError("ranges must be an iterable of (start, end) pairs") from exc
        if not (RANGE_MIN_INTERVALS <= len(raw_ranges) <= RANGE_MAX_INTERVALS):
            raise ValueError("ranges must contain between 1 and 16 intervals")

        parsed = []
        total_bytes = 0
        for pair in raw_ranges:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise ValueError("each range must be a (start, end) pair")
            start, end = pair
            # bool is an int subclass; endpoints must be genuine integers.
            if (
                isinstance(start, bool)
                or isinstance(end, bool)
                or not isinstance(start, int)
                or not isinstance(end, int)
            ):
                raise ValueError("range endpoints must be integers")
            if not (0 <= start < end <= size):
                raise ValueError(
                    "each range must satisfy 0 <= start < end <= message size"
                )
            total_bytes += end - start
            parsed.append((start, end))
        if total_bytes > RANGE_MAX_TOTAL_BYTES:
            raise ValueError("the sum of range lengths must not exceed 1 MiB")
        return parsed

    def read_ranges(self, id, ranges):
        """Read verified fragments from one indexed message.

        ``ranges`` is 1-16 half-open ``(start, end)`` intervals with integer
        endpoints satisfying ``0 <= start < end <= size``; they are returned
        in call order as a ``tuple[bytes, ...]``.  Overlapping intervals are
        allowed and the sum of fragment lengths is at most 1 MiB.

        The current payload is read and every aligned 64 KiB block touched by
        the intervals is checked against the index recorded at
        :meth:`index_payload` time.  A missing/changed/unverifiable touched
        block or an offline service raises :class:`UnreadablePayload(id)` and
        no fragment is returned.  Blocks outside the request are never read
        and their integrity is irrelevant.  The call never acknowledges the
        message; a concurrent acknowledgement during the read is treated as
        happening after it.
        """
        reference = self._message_reference(id)
        if reference is None:
            raise KeyError(id)
        message_id, filename, size, expected_digest = reference

        parsed = self._validate_ranges(ranges, size)

        index = self._payload_index_row(message_id)
        if index is None:
            raise PayloadNotIndexed(message_id)
        if (
            index["format"] != PAYLOAD_INDEX_FORMAT
            or int(index["block_size"]) != RANGE_BLOCK_SIZE
            or int(index["size"]) != size
            or bytes(index["digest"]) != expected_digest
        ):
            # The durable index does not describe the current message
            # identity/format; the caller must (re)build it.
            raise PayloadNotIndexed(message_id)
        packed = bytes(index["blocks"])
        block_count = int(index["block_count"])
        if len(packed) != block_count * 32:
            raise PayloadNotIndexed(message_id)
        block_digests = [packed[i * 32:(i + 1) * 32] for i in range(block_count)]

        # Every aligned block from the block containing each interval's first
        # byte through the block containing its last byte (end is exclusive, so
        # the last touched byte is end-1).
        needed = sorted(
            {
                block_index
                for start, end in parsed
                for block_index in range(
                    start // RANGE_BLOCK_SIZE,
                    (end - 1) // RANGE_BLOCK_SIZE + 1,
                )
            }
        )
        if any(b < 0 or b >= block_count for b in needed):
            # Defensive: range validation against the row size makes this
            # unreachable for a consistent index.
            raise PayloadNotIndexed(message_id)

        blocks = self._load_verified_blocks(
            message_id, filename, size, block_digests, needed
        )
        return tuple(
            _slice_blocks(blocks, start, end, RANGE_BLOCK_SIZE)
            for start, end in parsed
        )

    def _load_verified_blocks(self, message_id, filename, size, block_digests, needed):
        """Fetch the current touched blocks and verify each against the index.

        Returns ``{block_index: block_bytes}``.  Every transport, length or
        digest problem raises :class:`UnreadablePayload(message_id)`; no
        partial result is returned to the caller.
        """
        binding = self._binding_for_blob(filename)
        if (
            binding is not None
            and binding["transport"] == "http"
            and self.payload_url is not None
        ):
            return self._http_verified_blocks(
                message_id, filename, size, block_digests, needed
            )
        return self._local_verified_blocks(
            message_id, filename, size, block_digests, needed
        )

    def _local_verified_blocks(
        self, message_id, filename, size, block_digests, needed
    ):
        result = {}
        try:
            with (self.blobs / filename).open("rb") as stream:
                for block_index in needed:
                    start = block_index * RANGE_BLOCK_SIZE
                    length = min(RANGE_BLOCK_SIZE, size - start)
                    stream.seek(start)
                    data = stream.read(length)
                    if len(data) != length:
                        raise UnreadablePayload(message_id)
                    if hashlib.sha256(data).digest() != block_digests[block_index]:
                        raise UnreadablePayload(message_id)
                    result[block_index] = data
        except UnreadablePayload:
            raise
        except OSError as error:
            raise UnreadablePayload(message_id) from error
        return result

    def _http_get_blocks(self, key: str, indices) -> bytes:
        """Fetch several aligned blocks in one batched HTTP request.

        The upgraded service returns the requested block bytes concatenated in
        the order of ``indices``; block lengths are deterministic from the
        message size the client already knows, so the response needs no
        per-block framing and stays within the wire budget.
        """
        query = ",".join(str(int(i)) for i in indices)
        url = (
            f"{self.payload_url}/blobs/{urllib.parse.quote(key, safe='')}"
            f"{BLOCKS_HTTP_ROUTE_SUFFIX}?indices={query}"
        )
        request = urllib.request.Request(url, method="GET")
        try:
            with self._opener.open(request, timeout=None) as response:
                status = getattr(response, "status", None) or response.getcode()
                if status != 200:
                    raise OSError(
                        f"GET blocks for /blobs/{key} returned HTTP {status}"
                    )
                return response.read()
        except urllib.error.HTTPError as error:
            raise OSError(
                f"GET blocks for /blobs/{key} failed with HTTP {error.code}"
            ) from error
        except (OSError, http.client.HTTPException) as error:
            raise OSError(f"batch block download of {key} failed: {error}") from error

    def _http_verified_blocks(
        self, message_id, filename, size, block_digests, needed
    ):
        try:
            raw = self._http_get_blocks(filename, needed)
        except OSError as error:
            raise UnreadablePayload(message_id) from error

        expected_total = sum(
            min(RANGE_BLOCK_SIZE, size - block_index * RANGE_BLOCK_SIZE)
            for block_index in needed
        )
        if len(raw) != expected_total:
            raise UnreadablePayload(message_id)

        result = {}
        offset = 0
        for block_index in needed:
            length = min(RANGE_BLOCK_SIZE, size - block_index * RANGE_BLOCK_SIZE)
            data = raw[offset:offset + length]
            offset += length
            if len(data) != length:
                raise UnreadablePayload(message_id)
            if hashlib.sha256(data).digest() != block_digests[block_index]:
                raise UnreadablePayload(message_id)
            result[block_index] = data
        return result

    def acknowledge(self, message):
        """Delete a queue reference.  Metadata-only; works while offline."""
        with self._write_tx() as db:
            result = db.execute(
                "DELETE FROM messages WHERE id=?", (message,)
            ).rowcount
            db.execute(
                "DELETE FROM quarantined_messages WHERE message_id=?",
                (message,),
            )
        return bool(result)

    # ------------------------------------------------- quarantine / repair

    def quarantine(self, id) -> bool:
        """Take one suspicious message out of normal consumption.

        The message keeps its id, FIFO position, request bindings and range
        index, but :meth:`next` and :class:`DeliveryPool` skip it until a
        verified :meth:`repair_payload` installs a complete body.  Quarantine
        state is durable in the queue database and shared by every process
        (it is current-library operating state, never part of a checkpoint
        archive).

        A claim whose delivery file has not become visible is revoked and its
        budget released; the old token then has no authority and a late
        ``deliver`` returns ``None`` without leaving a final file or running
        its callback.  A claim whose complete ``<id>.msg`` is already visible
        is left alone (the original token may still confirm it) and this call
        returns ``False``.  Returns ``True`` for an existing message that is
        quarantined, including repeated calls, and ``False`` for a
        nonexistent one.
        """
        try:
            message_id = int(id)
        except (TypeError, ValueError):
            raise ValueError("id must be a message id")
        with self._write_tx() as db:
            row = db.execute(
                "SELECT id FROM messages WHERE id=?", (message_id,)
            ).fetchone()
            if row is None:
                return False
            outdir = self._delivery_outdir(db)
            visible_final = outdir is not None and (
                outdir / f"{message_id}.msg"
            ).is_file()
            try:
                claim = db.execute(
                    "SELECT state,final_name FROM delivery_claims WHERE message_id=?",
                    (message_id,),
                ).fetchone()
            except sqlite3.OperationalError:
                # delivery_claims is created lazily by DeliveryPool.
                claim = None
            if claim is not None and claim["state"] == "published":
                final_name = claim["final_name"] or f"{message_id}.msg"
                if outdir is not None and (outdir / final_name).is_file():
                    # Already delivered and merely awaiting confirmation:
                    # leave the successful token able to finish confirming.
                    return False
                # A published marker without the visible file is a stale/crashed
                # publication: revoke it and quarantine below.
            elif claim is None and visible_final:
                # A complete final file is visible (possibly from a crash that
                # lost the claim row) and may still be confirmed.
                return False
            # Revoke an incomplete claim (also a stale 'published' marker with
            # no visible file).  Quota is derived from claim rows, so deleting
            # it releases the bytes immediately.
            try:
                db.execute(
                    "DELETE FROM delivery_claims WHERE message_id=?", (message_id,)
                )
            except sqlite3.OperationalError:
                # delivery_claims is created lazily by DeliveryPool.
                pass
            db.execute(
                "INSERT OR IGNORE INTO quarantined_messages "
                "(message_id, quarantined_at) VALUES (?,?)",
                (message_id, time.time()),
            )
        return True

    def _delivery_outdir(self, db=None):
        """Durable delivery directory recorded by a :class:`DeliveryPool`.

        Pass the caller's open connection to avoid a second SQLite connection
        while a write transaction is held.
        """
        try:
            if db is not None:
                row = db.execute(
                    "SELECT outdir FROM delivery_config WHERE id=1"
                ).fetchone()
            else:
                with self._connect() as own:
                    row = own.execute(
                        "SELECT outdir FROM delivery_config WHERE id=1"
                    ).fetchone()
        except sqlite3.OperationalError:
            return None
        return None if row is None else Path(row["outdir"])

    def _repair_block_digests(self, message_id, size, digest):
        index = self._payload_index_row(message_id)
        if index is None:
            raise PayloadNotIndexed(message_id)
        if (
            index["format"] != PAYLOAD_INDEX_FORMAT
            or int(index["block_size"]) != RANGE_BLOCK_SIZE
            or int(index["size"]) != size
            or bytes(index["digest"]) != digest
        ):
            raise PayloadNotIndexed(message_id)
        packed = bytes(index["blocks"])
        block_count = int(index["block_count"])
        if len(packed) != block_count * 32:
            raise PayloadNotIndexed(message_id)
        expected_count = (size + RANGE_BLOCK_SIZE - 1) // RANGE_BLOCK_SIZE
        if block_count != expected_count:
            raise PayloadNotIndexed(message_id)
        return [packed[i * 32:(i + 1) * 32] for i in range(block_count)]

    @staticmethod
    def _read_mirror_blocks(path, size, block_digests):
        """Return trusted ``{block_index: bytes}`` from one local mirror.

        At most ``size`` bytes are read from the mirror.  A missing,
        unreadable, truncated or corrupt mirror simply contributes the blocks
        that still match; it is never modified.  A bad block is skipped and
        later blocks are still offered, so a local bad block never hides the
        intact bytes after it.
        """
        lengths = [
            min(RANGE_BLOCK_SIZE, size - index * RANGE_BLOCK_SIZE)
            for index in range(len(block_digests))
        ]
        result = {}
        try:
            stream = open(path, "rb")
        except (OSError, TypeError, ValueError):
            return result
        try:
            with stream:
                for block_index, length in enumerate(lengths):
                    data = stream.read(length)
                    if len(data) != length:
                        break
                    if hashlib.sha256(data).digest() == block_digests[block_index]:
                        result[block_index] = data
        except OSError:
            pass
        return result

    def _install_local_payload(self, blob_key: str, body: bytes) -> None:
        """Atomically replace one local payload and verify the result."""
        target = self.blobs / blob_key
        staged = None
        try:
            with NamedTemporaryFile(
                dir=self.blobs, prefix=".repair-", suffix=".part", delete=False
            ) as output:
                staged = Path(output.name)
                output.write(body)
                output.flush()
                os.fsync(output.fileno())
            os.replace(staged, target)
            staged = None
        except OSError:
            raise
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)
        try:
            with open(target, "rb") as stream:
                readback = stream.read(len(body) + 1)
        except OSError as error:
            raise OSError(f"local payload {blob_key} failed readback") from error
        if len(readback) != len(body) or hashlib.sha256(readback).digest() != hashlib.sha256(body).digest():
            raise OSError(f"local payload {blob_key} failed readback verification")

    def _install_http_payload(self, blob_key: str, body: bytes) -> None:
        """Install one repaired body on the HTTP service and verify it.

        The message is quarantined during the repair, so no consumer can
        observe the brief window in which a corrupt service copy is removed
        and replaced by the verified body.
        """
        try:
            self._http_put(blob_key, body)
        except ValueError as error:
            # Same key, different (corrupt) content: delete and re-upload.
            try:
                self._http_delete(blob_key)
                self._http_put(blob_key, body)
            except ValueError as retry_error:  # pragma: no cover - defensive
                raise OSError(
                    f"payload service refused repaired body for {blob_key}: "
                    f"{retry_error}"
                ) from error
        try:
            readback = self._http_get(blob_key)
        except OSError as error:
            raise OSError(
                f"payload service could not serve repaired {blob_key}"
            ) from error
        if len(readback) != len(body) or hashlib.sha256(readback).digest() != hashlib.sha256(body).digest():
            raise OSError(
                f"payload service returned wrong bytes for repaired {blob_key}"
            )

    def repair_payload(self, id, replicas, before_install=None) -> bool:
        """Rebuild one quarantined message from local mirror files.

        ``replicas`` is 1-4 local file paths holding candidate bytes of the
        same message.  Using the message's previously established 64 KiB
        block index (including the short final block) every aligned block is
        checked; the body is assembled from whichever mirror supplies the
        first trusted copy of each block, then its length and whole-body
        SHA-256 are checked.  Mirrors may be missing, truncated or contain
        bad blocks as long as every block has at least one trusted copy.
        Mirrors are only read (never modified), each at most the original body
        length.

        The optional ``before_install()`` runs after the complete candidate
        has verified and before the target payload is touched; other
        processes may submit, reserve, acknowledge and consume meanwhile.  The
        new body is installed so it takes effect in one step, and the
        quarantine is only lifted after the original local store or HTTP
        service can serve the correct body.  If the message was acknowledged
        while ``before_install`` ran, ``False`` is returned and it is never
        resurrected.

        Returns ``True`` when the repair is installed and the message can be
        consumed again.  Invalid arguments or a message that is not
        quarantined raise ``ValueError``; a missing message raises
        ``KeyError(id)``; a missing/mismatched index raises
        :class:`PayloadNotIndexed`; an unassemblable candidate raises
        :class:`UnreadablePayload` (the last two keep the quarantine).  An
        I/O failure while writing/verifying the target raises ``OSError`` and
        keeps the quarantine for a retry.  The original id, FIFO order,
        request bindings and block index are preserved; old delivery tokens
        stay revoked.  The caller serializes quarantine/repair of one message;
        unrelated normal operations may run concurrently.
        """
        # --- argument validation -------------------------------------------
        if isinstance(replicas, (str, bytes, bytearray)):
            raise ValueError("replicas must be 1-4 local file paths")
        try:
            raw_replicas = list(replicas)
        except TypeError as error:
            raise ValueError("replicas must be 1-4 local file paths") from error
        if not (1 <= len(raw_replicas) <= QUARANTINE_MAX_REPLICAS):
            raise ValueError(
                f"replicas must contain between 1 and {QUARANTINE_MAX_REPLICAS} paths"
            )
        mirror_paths = []
        for replica in raw_replicas:
            try:
                mirror_paths.append(os.fspath(replica))
            except TypeError as error:
                raise ValueError("replicas must be local file paths") from error
        if before_install is not None and not callable(before_install):
            raise ValueError("before_install must be callable")
        try:
            message_id = int(id)
        except (TypeError, ValueError):
            raise ValueError("id must be a message id")

        exists, quarantined, reference = self._quarantine_snapshot(message_id)
        if not exists:
            raise KeyError(id)
        if not quarantined:
            raise ValueError(f"message {message_id} is not quarantined")
        _mid, _filename, size, digest = reference

        block_digests = self._repair_block_digests(message_id, size, digest)

        # --- assemble and verify the complete candidate -------------------
        trusted = {}
        for path in mirror_paths:
            for block_index, data in self._read_mirror_blocks(
                path, size, block_digests
            ).items():
                trusted.setdefault(block_index, data)
        missing = [index for index in range(len(block_digests)) if index not in trusted]
        if missing:
            raise UnreadablePayload(message_id)
        body = b"".join(trusted[index] for index in range(len(block_digests)))
        if len(body) != size or hashlib.sha256(body).digest() != digest:
            raise UnreadablePayload(message_id)

        # --- callback, then install ---------------------------------------
        if before_install is not None:
            before_install()

        exists, still_quarantined, current = self._quarantine_snapshot(message_id)
        if not exists or current != reference:
            # Acknowledged (or otherwise changed) while the callback ran: do
            # not install and never let the message reappear.
            return False
        if not still_quarantined:
            # Someone else already lifted the quarantine; treat as done.
            return True

        binding = self._binding_for_blob(_filename)
        if (
            binding is not None
            and binding["transport"] == "http"
            and self.payload_url is not None
        ):
            self._install_http_payload(_filename, body)
        else:
            self._install_local_payload(_filename, body)

        # The original store can now serve the correct body.  Only then lift
        # the quarantine; an acknowledgement that raced the install must not
        # be undone.
        exists, _quarantined, current = self._quarantine_snapshot(message_id)
        if not exists or current != reference:
            return False
        with self._write_tx() as db:
            db.execute(
                "DELETE FROM quarantined_messages WHERE message_id=?",
                (message_id,),
            )
        return True

    # --------------------------------------------------------------- collect

    def collect(self):
        """Reclaim unreferenced finalized local and remote payloads.

        Returns the sorted tuple of keys actually deleted.  Published payloads
        (rows in ``messages``) are never touched, and a key with a durable
        pending binding whose owner process is still alive is protected so an
        overlapping upload can still publish.  Orphaned bindings from killed
        producers are reclaimed.  A live checkpoint export additionally
        protects every payload captured in its metadata cut; a killed export
        loses that protection and its hidden staging directory is removed so
        the same archive path can be retried.  Remote failures raise OSError
        and the call is safely rerunnable.
        """
        with self._connect() as db:
            active = {row[0] for row in db.execute("SELECT file FROM messages")}
            bindings = db.execute(
                "SELECT blob_key, message_id, pid, starttime FROM requests"
            ).fetchall()
            exports = db.execute(
                "SELECT id, archive, stage, pid, starttime "
                "FROM checkpoint_exports"
            ).fetchall()
            protected_rows = db.execute(
                "SELECT export_id, blob_key FROM checkpoint_protected"
            ).fetchall()

        protected = set()
        for binding in bindings:
            if binding["message_id"] is None and _owner_alive(
                int(binding["pid"]), binding["starttime"]
            ):
                protected.add(binding["blob_key"])

        live_exports = set()
        dead_exports = []
        for export in exports:
            if _owner_alive(int(export["pid"]), export["starttime"]):
                live_exports.add(int(export["id"]))
            else:
                dead_exports.append(export)
        for row in protected_rows:
            if int(row["export_id"]) in live_exports:
                protected.add(row["blob_key"])

        # Reap killed/abandoned exports: drop their metadata protection and
        # remove the hidden staging directory so a retry starts clean.
        for export in dead_exports:
            stage = Path(export["stage"])
            shutil.rmtree(stage, ignore_errors=True)
            with self._write_tx() as db:
                db.execute(
                    "DELETE FROM checkpoint_protected WHERE export_id=?",
                    (export["id"],),
                )
                db.execute(
                    "DELETE FROM checkpoint_exports WHERE id=?", (export["id"],)
                )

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

    # ------------------------------------------------------------ checkpoint

    def checkpoint(self, archive, after_cut=None):
        """Export a consistent, self-contained disaster-recovery archive.

        See the module-level :func:`checkpoint` function for the contract.
        Only one export per library may be active at a time.
        """
        archive_path = Path(archive)
        if archive_path.exists():
            raise FileExistsError(archive_path)
        if after_cut is not None and not callable(after_cut):
            raise ValueError("after_cut must be callable")

        archive_path.parent.mkdir(parents=True, exist_ok=True)
        stage = archive_path.parent / (
            f"{ARCHIVE_TMP_PREFIX}{archive_path.name}-{os.getpid()}-{uuid.uuid4().hex}"
        )
        try:
            stage.mkdir()
            cut = self._checkpoint_cut(archive_path, stage)
            # The cut is committed and its payloads are protected.  The hook
            # runs with no SQLite transaction held, before any cut body is
            # read; other processes may commit, acknowledge, deliver and
            # collect while it (or a remote read) is waiting.
            if after_cut is not None:
                after_cut()
            stage_blobs = stage / ARCHIVE_BLOB_DIR
            stage_blobs.mkdir()
            for message in cut["messages"]:
                self._stage_cut_payload(message, stage_blobs)
            self._write_manifest(stage, self._build_manifest(cut))
            _fsync_directory(stage_blobs)
            _fsync_directory(stage)
            with self._write_tx() as db:
                db.execute(
                    "DELETE FROM checkpoint_protected WHERE export_id=?",
                    (cut["export_id"],),
                )
                db.execute(
                    "DELETE FROM checkpoint_exports WHERE id=?",
                    (cut["export_id"],),
                )
            # The archive appears under its final name only after every cut
            # payload has been verified; never replace an existing target.
            _rename_no_replace(stage, archive_path)
            _fsync_directory(archive_path.parent)
        except BaseException:
            shutil.rmtree(stage, ignore_errors=True)
            try:
                with self._write_tx() as db:
                    row = db.execute(
                        "SELECT id FROM checkpoint_exports WHERE stage=?",
                        (str(stage),),
                    ).fetchone()
                    if row is not None:
                        db.execute(
                            "DELETE FROM checkpoint_protected WHERE export_id=?",
                            (row["id"],),
                        )
                        db.execute(
                            "DELETE FROM checkpoint_exports WHERE id=?",
                            (row["id"],),
                        )
            except sqlite3.Error:
                pass
            raise
        return archive_path

    def _checkpoint_cut(self, archive_path: Path, stage: Path):
        """Take one consistent metadata snapshot and register its protection."""
        # Reap exports whose owner process is gone first, including any stage
        # directory they left behind; their keys must be collectable again.
        with self._connect() as db:
            exports = db.execute(
                "SELECT id, stage, pid, starttime FROM checkpoint_exports"
            ).fetchall()
        dead = [
            row for row in exports
            if not _owner_alive(int(row["pid"]), row["starttime"])
        ]
        for row in dead:
            shutil.rmtree(Path(row["stage"]), ignore_errors=True)

        now = time.time()
        pid = os.getpid()
        starttime = _proc_starttime(pid)
        with self._write_tx() as db:
            in_flight = db.execute(
                "SELECT id FROM checkpoint_exports LIMIT 1"
            ).fetchone()
            if in_flight is not None:
                raise RuntimeError(
                    "a checkpoint export is already in progress for this library"
                )
            message_rows = db.execute(
                "SELECT id,file,size,digest FROM messages ORDER BY id"
            ).fetchall()
            if len(message_rows) > MAX_MESSAGES:
                raise ValueError("library exceeds the 100000 message archive limit")
            # The highest id ever allocated.  With AUTOINCREMENT the durable
            # sqlite_sequence counter survives the deletion of every message
            # row; MAX(messages.id) is the fallback for legacy libraries.
            sequence = db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='messages'"
            ).fetchone()
            if sequence is not None:
                max_id = int(sequence["seq"])
            else:
                max_row = db.execute(
                    "SELECT MAX(id) AS max_id FROM messages"
                ).fetchone()
                max_id = 0 if max_row["max_id"] is None else int(max_row["max_id"])
            # Only published, successful bindings (message_id not NULL),
            # including bindings whose message has since been acknowledged.
            request_rows = db.execute(
                "SELECT request_key, blob_key, size, digest, message_id, transport "
                "FROM requests WHERE message_id IS NOT NULL ORDER BY request_key"
            ).fetchall()
            if len(request_rows) > MAX_REQUESTS:
                raise ValueError("library exceeds the 100000 request-key archive limit")
            cursor = db.execute(
                "INSERT INTO checkpoint_exports "
                "(archive, stage, pid, starttime, created_at) VALUES (?,?,?,?,?)",
                (str(archive_path), str(stage), pid, starttime, now),
            )
            export_id = int(cursor.lastrowid)
            db.executemany(
                "INSERT INTO checkpoint_protected (export_id, blob_key) VALUES (?,?)",
                [(export_id, row["file"]) for row in message_rows],
            )

        messages = [
            {
                "id": int(row["id"]),
                "blob": row["file"],
                "size": int(row["size"]),
                "digest": bytes(row["digest"]).hex(),
                "transport": self._cut_transport(row["file"]),
            }
            for row in message_rows
        ]
        requests = [
            {
                "request_id": row["request_key"],
                "blob": row["blob_key"],
                "size": int(row["size"]),
                "digest": bytes(row["digest"]).hex(),
                "message_id": int(row["message_id"]),
                "transport": row["transport"],
            }
            for row in request_rows
        ]
        return {
            "export_id": export_id,
            "max_id": max_id,
            "messages": messages,
            "requests": requests,
        }

    def _cut_transport(self, blob_key: str) -> str:
        """Resolve the transport of a cut payload exactly like open_payload."""
        binding = self._binding_for_blob(blob_key)
        if binding is not None and binding["transport"] == "http" and self.payload_url:
            return "http"
        return "local"

    def _stage_cut_payload(self, message, stage_blobs: Path) -> None:
        """Stream one cut payload into the staging archive and verify it."""
        message_id = message["id"]
        blob_key = message["blob"]
        size = message["size"]
        expected = bytes.fromhex(message["digest"])
        target = stage_blobs / blob_key
        staged = target.with_name(
            f".part-{blob_key}-{os.getpid()}-{uuid.uuid4().hex[:16]}"
        )
        try:
            try:
                if message["transport"] == "http":
                    source = self._http_open("GET", blob_key)
                else:
                    source = (self.blobs / blob_key).open("rb")
            except OSError as error:
                raise UnreadablePayload(message_id) from error
            digest = hashlib.sha256()
            total = 0
            try:
                with source, open(staged, "wb") as output:
                    while True:
                        chunk = source.read(DELIVERY_CHUNK_SIZE)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > size:
                            break
                        digest.update(chunk)
                        output.write(chunk)
                    output.flush()
                    os.fsync(output.fileno())
            except (OSError, http.client.HTTPException) as error:
                raise UnreadablePayload(message_id) from error
            if total != size or digest.digest() != expected:
                raise UnreadablePayload(message_id)
            os.replace(staged, target)
            staged = None
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)

    @staticmethod
    def _build_manifest(cut) -> dict:
        return {
            "format": ARCHIVE_FORMAT,
            "created_at": time.time(),
            "max_id": cut["max_id"],
            "messages": cut["messages"],
            "requests": cut["requests"],
        }

    def _write_manifest(self, stage: Path, manifest: dict) -> None:
        target = stage / ARCHIVE_MANIFEST
        staged = target.with_name(f".{ARCHIVE_MANIFEST}.{uuid.uuid4().hex}.part")
        try:
            with open(staged, "wb") as output:
                output.write(
                    json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
                )
                output.write(b"\n")
                output.flush()
                os.fsync(output.fileno())
            os.replace(staged, target)
            staged = None
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)


def checkpoint(mailbox: Mailbox, archive, after_cut=None) -> Path:
    """Export ``mailbox`` to a self-contained disaster-recovery archive.

    One consistent metadata cut fixes the ids, FIFO order, lengths and SHA-256
    digests of every unacknowledged message, the highest allocated message id
    at cut time, and every successful ``request_id`` binding with its original
    message id (including acknowledged ones).  Unpublished requests and
    consumer delivery tokens are not part of the cut.  At most one export per
    library may run at once.

    ``archive`` must not exist yet; the final directory appears only after all
    cut payloads have been copied and verified, so an interrupted export is
    never visible.  Missing or corrupt cut bodies raise
    :class:`UnreadablePayload`; an existing target raises
    :class:`FileExistsError`.  Returns the archive :class:`Path`.
    """
    if not isinstance(mailbox, Mailbox):
        raise ValueError("mailbox must be a blobqueue.Mailbox instance")
    return mailbox.checkpoint(archive, after_cut=after_cut)


def restore(archive, destination, receipts=None) -> Mailbox:
    """Rebuild a local :class:`Mailbox` from a checkpoint archive.

    The destination must not exist; on any failure nothing is left under that
    final path.  Every archived body and the manifest metadata are verified
    before publication.  When ``receipts`` (a downstream
    :class:`DeliveryPool` delivery directory, kept quiescent during the call)
    contains a matching ``<id>.msg`` for an archived message, that message is
    treated as already delivered and is omitted from the restored queue; an
    existing receipt whose length or digest does not match raises
    :class:`InvalidReceipt` (a :class:`ValueError`).  Receipts beyond the cut
    only raise the restored library's id lower bound.  Returns the reopened
    local mailbox rooted at ``destination/queue.db`` and
    ``destination/blobs``.
    """
    archive_path = Path(archive)
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError(destination)

    manifest = _load_validate_manifest(archive_path)
    delivered, receipt_floor = _scan_receipts(receipts, manifest)

    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = destination.parent / (
        f".restore-{destination.name}-{os.getpid()}-{uuid.uuid4().hex}"
    )
    stage_blobs = stage / "blobs"
    try:
        stage_blobs.mkdir(parents=True)
        restored_messages = []
        for message in manifest["messages"]:
            if message["id"] in delivered:
                # Downstream already holds this exact payload: do not redeliver
                # and do not need a local copy of its bytes.
                continue
            _copy_verify_archive_blob(archive_path, stage_blobs, message)
            restored_messages.append(message)

        db_path = stage / "queue.db"
        db = sqlite3.connect(db_path)
        try:
            db.execute("BEGIN IMMEDIATE")
            for statement in SCHEMA_STATEMENTS:
                db.execute(statement)
            now = time.time()
            for message in restored_messages:
                db.execute(
                    "INSERT INTO messages (id,file,size,digest) VALUES (?,?,?,?)",
                    (
                        message["id"],
                        message["blob"],
                        message["size"],
                        bytes.fromhex(message["digest"]),
                    ),
                )
            # Replay-safe successful request bindings.  Unpublished requests
            # were not archived; restored rows are treated as already settled,
            # so the pid/starttime owner fields are inert placeholders.
            for request in manifest["requests"]:
                db.execute(
                    "INSERT INTO requests ("
                    "request_key, blob_key, size, digest, message_id, "
                    "transport, pid, starttime, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,0,NULL,?,?)",
                    (
                        request["request_id"],
                        request["blob"],
                        request["size"],
                        bytes.fromhex(request["digest"]),
                        request["message_id"],
                        request["transport"],
                        now,
                        now,
                    ),
                )
            floor = max(
                [
                    manifest["max_id"],
                    receipt_floor,
                    max((m["id"] for m in restored_messages), default=0),
                ]
                + [r["message_id"] for r in manifest["requests"]]
            )
            if floor > SQLITE_MAX_INTEGER:
                raise ValueError("restored id floor exceeds the SQLite integer limit")
            if floor > 0:
                # sqlite_sequence only exists after the first AUTOINCREMENT
                # row; a throwaway insert materializes it.  Delete any
                # messages counter left by the explicit-id inserts above and
                # park the durable counter at the restored id floor.
                db.execute(
                    "INSERT INTO checkpoint_exports "
                    "(archive, stage, pid, starttime, created_at) "
                    "VALUES ('','',0,NULL,0)"
                )
                db.execute(
                    "DELETE FROM sqlite_sequence WHERE name='messages'"
                )
                db.execute(
                    "INSERT INTO sqlite_sequence(name, seq) VALUES('messages', ?)",
                    (floor,),
                )
                db.execute("DELETE FROM checkpoint_exports")
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        _fsync_directory(stage_blobs)
        _fsync_directory(stage)
        _rename_no_replace(stage, destination)
        _fsync_directory(destination.parent)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise

    return Mailbox(destination / "queue.db", destination / "blobs")


def _rename_no_replace(stage: Path, target: Path) -> None:
    """Atomically move ``stage`` to ``target``, failing if ``target`` exists."""
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        result = libc.renameat2(
            -100, os.fsencode(str(stage)), -100, os.fsencode(str(target)), 1
        )
        if result == 0:
            return
        code = ctypes.get_errno()
        if code == errno.ENOSYS:
            raise AttributeError("renameat2 unavailable")
        if code == errno.EEXIST:
            raise FileExistsError(target)
        raise OSError(code, os.strerror(code), str(target))
    except AttributeError:
        # Portable fallback: the public entry points already rejected an
        # existing target, so a raise here means a racy external creator.
        if target.exists():
            raise FileExistsError(target)
        os.rename(stage, target)


def _load_validate_manifest(archive_path: Path) -> dict:
    manifest_path = archive_path / ARCHIVE_MANIFEST
    try:
        with open(manifest_path, "rb") as handle:
            manifest = json.loads(handle.read().decode("utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"archive is missing {ARCHIVE_MANIFEST}") from exc
    except (OSError, ValueError, UnicodeDecodeError) as exc:
        raise ValueError("archive manifest is unreadable or invalid") from exc
    if not isinstance(manifest, dict) or manifest.get("format") != ARCHIVE_FORMAT:
        raise ValueError("archive manifest has an unknown format")

    max_id = manifest.get("max_id")
    if not isinstance(max_id, int) or isinstance(max_id, bool) or max_id < 0:
        raise ValueError("archive manifest has an invalid max_id")

    messages = manifest.get("messages")
    if not isinstance(messages, list) or len(messages) > MAX_MESSAGES:
        raise ValueError("archive manifest has an invalid messages section")
    seen_ids, seen_blobs = set(), set()
    previous_id = 0
    for message in messages:
        if not isinstance(message, dict):
            raise ValueError("archive manifest has an invalid message entry")
        mid = message.get("id")
        blob = message.get("blob")
        size = message.get("size")
        digest = message.get("digest")
        transport = message.get("transport")
        if (
            not isinstance(mid, int) or isinstance(mid, bool) or mid <= 0
            or not isinstance(blob, str) or not BLOB_NAME_RE.fullmatch(blob)
            or not isinstance(size, int) or isinstance(size, bool)
            or not 0 <= size <= MAX_BODY
            or not isinstance(digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
            or transport not in ("local", "http")
        ):
            raise ValueError("archive manifest has an invalid message entry")
        if mid in seen_ids or blob in seen_blobs or mid <= previous_id:
            raise ValueError("archive manifest has duplicate or unordered messages")
        if mid > max_id:
            raise ValueError("archive message id exceeds the archived max_id")
        seen_ids.add(mid)
        seen_blobs.add(blob)
        previous_id = mid
    if not messages and max_id != 0:
        raise ValueError("archive max_id must be zero when no messages are cut")

    requests = manifest.get("requests")
    if not isinstance(requests, list) or len(requests) > MAX_REQUESTS:
        raise ValueError("archive manifest has an invalid requests section")
    # Acknowledged bindings keep their original id, which may be above the
    # highest still-live cut id; both sources bound the valid id range.
    id_ceiling = max(
        [max_id]
        + [int(r.get("message_id")) for r in requests
           if isinstance(r, dict) and isinstance(r.get("message_id"), int)
           and not isinstance(r.get("message_id"), bool)]
    )
    seen_keys, seen_request_blobs = set(), set()
    for request in requests:
        if not isinstance(request, dict):
            raise ValueError("archive manifest has an invalid request entry")
        key = request.get("request_id")
        blob = request.get("blob")
        size = request.get("size")
        digest = request.get("digest")
        original_id = request.get("message_id")
        transport = request.get("transport")
        if (
            not isinstance(key, str) or not REQUEST_KEY_RE.fullmatch(key)
            or not isinstance(blob, str) or not BLOB_NAME_RE.fullmatch(blob)
            or not isinstance(size, int) or isinstance(size, bool)
            or not 0 <= size <= MAX_BODY
            or not isinstance(digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
            or not isinstance(original_id, int) or isinstance(original_id, bool)
            or original_id <= 0 or original_id > id_ceiling
            or transport not in ("local", "http")
        ):
            raise ValueError("archive manifest has an invalid request entry")
        if key in seen_keys or blob in seen_request_blobs:
            raise ValueError("archive manifest has duplicate request bindings")
        seen_keys.add(key)
        seen_request_blobs.add(blob)

    blob_dir = archive_path / ARCHIVE_BLOB_DIR
    if not blob_dir.is_dir():
        raise ValueError("archive is missing its blob directory")
    archived_blobs = set()
    for entry in blob_dir.iterdir():
        if not entry.is_file() or not BLOB_NAME_RE.fullmatch(entry.name):
            raise ValueError("archive blob directory contains unexpected files")
        archived_blobs.add(entry.name)
    if archived_blobs != seen_blobs:
        raise ValueError("archive blobs do not match the manifest")
    return manifest


def _scan_receipts(receipts, manifest: dict):
    """Classify delivery receipts against the cut.

    Returns ``(delivered_ids, id_floor)``: matching receipts for cut messages
    mark them delivered; every well-formed receipt id raises the id floor.
    """
    if receipts is None:
        return set(), 0
    receipt_dir = Path(receipts)
    if not receipt_dir.is_dir():
        raise ValueError("receipts path is not a directory")
    by_id = {message["id"]: message for message in manifest["messages"]}
    delivered = set()
    floor = 0
    for entry in sorted(receipt_dir.iterdir()):
        match = RECEIPT_NAME_RE.fullmatch(entry.name)
        if match is None:
            # Names outside the <decimal-positive-id>.msg namespace are not
            # delivery receipts and cannot participate in restore.
            continue
        if not entry.is_file():
            continue
        receipt_id = int(match.group(0).split(".", 1)[0])
        if receipt_id > SQLITE_MAX_INTEGER:
            raise ValueError("receipt id exceeds the SQLite integer limit")
        floor = max(floor, receipt_id)
        message = by_id.get(receipt_id)
        if message is None:
            # Outside the cut: only the id lower bound is affected.
            continue
        try:
            actual_size = entry.stat().st_size
            digest = hashlib.sha256()
            with open(entry, "rb") as handle:
                while True:
                    chunk = handle.read(DELIVERY_CHUNK_SIZE)
                    if not chunk:
                        break
                    digest.update(chunk)
        except OSError as exc:
            raise InvalidReceipt(receipt_id) from exc
        if (
            actual_size != message["size"]
            or digest.hexdigest() != message["digest"]
        ):
            raise InvalidReceipt(receipt_id)
        delivered.add(receipt_id)
    return delivered, floor


def _copy_verify_archive_blob(archive_path: Path, stage_blobs: Path, message) -> None:
    """Copy one archived payload into the restore staging area, verifying it."""
    message_id = message["id"]
    blob_key = message["blob"]
    size = message["size"]
    expected = bytes.fromhex(message["digest"])
    source_path = archive_path / ARCHIVE_BLOB_DIR / blob_key
    target = stage_blobs / blob_key
    staged = target.with_name(
        f".part-{blob_key}-{os.getpid()}-{uuid.uuid4().hex[:16]}"
    )
    try:
        try:
            source = open(source_path, "rb")
        except OSError as exc:
            raise UnreadablePayload(message_id) from exc
        digest = hashlib.sha256()
        total = 0
        try:
            with source, open(staged, "wb") as output:
                while True:
                    chunk = source.read(DELIVERY_CHUNK_SIZE)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > size:
                        break
                    digest.update(chunk)
                    output.write(chunk)
                output.flush()
                os.fsync(output.fileno())
        except OSError as exc:
            raise UnreadablePayload(message_id) from exc
        if total != size or digest.digest() != expected:
            raise UnreadablePayload(message_id)
        os.replace(staged, target)
        staged = None
    finally:
        if staged is not None:
            staged.unlink(missing_ok=True)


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
                "CREATE TABLE IF NOT EXISTS delivery_config ("
                "id INTEGER PRIMARY KEY, outdir TEXT NOT NULL)"
            )
            # Record the delivery directory so Mailbox.quarantine() can tell a
            # complete, visible <id>.msg (confirmation still allowed) from a
            # revoked, unpublished claim, in every process.
            if db.execute("SELECT outdir FROM delivery_config WHERE id=1").fetchone() is None:
                db.execute(
                    "INSERT INTO delivery_config (id, outdir) VALUES (1, ?)",
                    (str(self.outdir),),
                )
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
            # messages are skipped - (b) is not held by a live claim or
            # already published, and (c) is not quarantined for repair.
            candidate = db.execute(
                "SELECT m.id AS id, m.size AS size FROM messages AS m "
                "WHERE m.size <= ? "
                "  AND m.id NOT IN (SELECT message_id FROM quarantined_messages) "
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

    def _reserve_specific(self, worker, ttl, message_id):
        """Claim one explicitly chosen eligible message.

        Harness-only hook used by the disaster-recovery acceptance workers,
        which must deliver a non-head message (for example C while B remains
        queued).  It applies the same worker, budget, expiry and claim-fence
        rules as :meth:`reserve`; returns ``(id, token, size)`` or ``None``.
        """
        if not isinstance(worker, str) or not DELIVERY_WORKER_RE.fullmatch(worker):
            raise ValueError("worker must be 1-64 ASCII alphanumeric characters")
        if isinstance(ttl, bool) or not isinstance(ttl, int) or not (
            DELIVERY_TTL_MIN <= ttl <= DELIVERY_TTL_MAX
        ):
            raise ValueError("ttl must be an integer in [1, 3600] seconds")
        message_id = int(message_id)
        now = self._now()
        token = uuid.uuid4().hex
        with self.mailbox._write_tx() as db:
            held = db.execute(
                "SELECT message_id FROM delivery_claims "
                "WHERE worker=? AND state='active' AND expires_at > ?",
                (worker, now),
            ).fetchone()
            if held is not None:
                return None
            candidate = db.execute(
                "SELECT m.id AS id, m.size AS size FROM messages AS m "
                "WHERE m.id=? "
                "  AND m.id NOT IN (SELECT message_id FROM quarantined_messages) "
                "  AND NOT EXISTS ("
                "      SELECT 1 FROM delivery_claims AS c "
                "      WHERE c.message_id = m.id "
                "        AND (c.state='published' "
                "             OR (c.state='active' AND c.expires_at > ?))"
                "  )",
                (message_id, now),
            ).fetchone()
            if candidate is None:
                return None
            size = int(candidate["size"])
            used_row = db.execute(
                "SELECT COALESCE(SUM(m.size), 0) AS used "
                "FROM delivery_claims AS c "
                "JOIN messages AS m ON m.id = c.message_id "
                "WHERE c.state='published' "
                "   OR (c.state='active' AND c.expires_at > ?)",
                (now,),
            ).fetchone()
            if self.byte_limit - int(used_row["used"]) < size:
                return None
            expires_at = now + ttl
            db.execute(
                "INSERT INTO delivery_claims ("
                "message_id,worker,token,claimed_at,expires_at,state,"
                "final_name,published_at,updated_at) "
                "VALUES (?,?,?,?,?,'active',NULL,NULL,?) "
                "ON CONFLICT(message_id) DO UPDATE SET "
                "worker=excluded.worker, token=excluded.token, "
                "claimed_at=excluded.claimed_at, expires_at=excluded.expires_at, "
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
