"""Independent HTTP payload service for the blob queue.

Run with::

    python3 -m blobservice DIR PORT

The service binds to loopback only and stores every finalized payload as
``<DIR>/<32 lowercase hex>.blob``.  Uploads are spooled to a hidden
temporary file and atomically renamed into place, so a disconnected half
upload never appears under its final key.  Only the Python standard library
is used.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shutil
import signal
import stat
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MAX_BODY = 16 * 1024 * 1024
MAX_BLOBS = 100_000
# Verifiable range reads divide payloads into aligned 64 KiB blocks; this
# must match blobqueue.RANGE_BLOCK_SIZE (library and service ship together).
RANGE_BLOCK_SIZE = 64 * 1024
MAX_BLOCK_INDICES_PER_REQUEST = 4096
BLOB_KEY_RE = re.compile(r"^[0-9a-f]{32}\.blob$")
_TEMP_PREFIX = ".upload-"
_TEMP_SUFFIX = ".part"
_DIR_LOCK_NAME = ".blobservice.lock"


class RangeNotSatisfiable(Exception):
    """Raised internally when a single byte Range cannot be served (416)."""


class PayloadTooLarge(Exception):
    pass


def _fsync_directory(directory: Path) -> None:
    """Best-effort durability barrier for directory entry changes."""
    try:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        fd = os.open(directory, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def cleanup_stale_temps(directory: Path) -> None:
    """Remove upload spool files left by a previous (killed) service."""
    for path in directory.glob(f"{_TEMP_PREFIX}*{_TEMP_SUFFIX}"):
        try:
            path.unlink()
        except OSError:
            pass


def acquire_directory_lock(directory: Path):
    """Hold an exclusive flock on the directory's lock file.

    The kernel releases the lock when the process exits (even on SIGKILL),
    preventing two service processes from serving one library directory.
    """
    lock_path = directory / _DIR_LOCK_NAME
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    handle.seek(0)
    handle.truncate()
    handle.write(f"{os.getpid()}\n")
    handle.flush()
    return handle


class BlobServiceServer(ThreadingHTTPServer):
    """Threaded loopback server owning one exclusive blob directory."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address, blob_dir: Path):
        self.blob_dir = Path(blob_dir)
        # Serializes the compare-and-commit section of PUT/DELETE so concurrent
        # writers cannot observe a half-committed namespace.
        self.commit_lock = threading.Lock()
        self._temp_counter = 0
        self._temp_counter_lock = threading.Lock()
        super().__init__(server_address, BlobServiceHandler)

    def next_temp_name(self) -> Path:
        with self._temp_counter_lock:
            self._temp_counter += 1
            counter = self._temp_counter
        return self.blob_dir / (
            f"{_TEMP_PREFIX}{os.getpid()}-{threading.get_ident()}-{counter}{_TEMP_SUFFIX}"
        )

    def blob_count(self) -> int:
        count = 0
        try:
            with os.scandir(self.blob_dir) as entries:
                for entry in entries:
                    if BLOB_KEY_RE.fullmatch(entry.name):
                        count += 1
        except FileNotFoundError:
            return 0
        return count


class BlobServiceHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "blobservice/1.0"

    # ------------------------------------------------------------------ utils

    def log_message(self, fmt, *args):  # concise stderr logging
        try:
            sys.stderr.write(
                f"[blobservice {self.address_string()}] " + (fmt % args) + "\n"
            )
            sys.stderr.flush()
        except Exception:
            pass

    def _reply_json(self, status: int, payload) -> None:
        try:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except OSError:
            self.close_connection = True

    def _reply_empty(self, status: int) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except OSError:
            self.close_connection = True

    def _route_key(self):
        """Return "" for /blobs, the validated key for /blobs/<key>, or None."""
        parsed = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(parsed.path)
        if path == "/blobs":
            return ""
        prefix = "/blobs/"
        if not path.startswith(prefix):
            self._reply_json(404, {"error": "not found"})
            return None
        key = path[len(prefix):]
        if not key or "/" in key or not BLOB_KEY_RE.fullmatch(key):
            self._reply_json(400, {"error": "invalid blob key"})
            return None
        return key

    def handle_expect_100(self) -> bool:
        """Decide on ``Expect: 100-continue`` before the body is read.

        Reject an oversized declared body with a final 413 (and close the
        connection) instead of promising to receive it.  Otherwise send the
        standard interim 100 response.
        """
        content_length = self.headers.get("Content-Length")
        if content_length is not None:
            try:
                declared = int(content_length)
            except ValueError:
                self._reply_json(400, {"error": "invalid Content-Length"})
                return False
            if declared > MAX_BODY:
                self.close_connection = True
                self._reply_json(413, {"error": "payload exceeds 16 MiB"})
                return False
        self.send_response_only(100)
        self.end_headers()
        return True

    def _spool_body(self, tmp_path: Path):
        """Read the request body into tmp_path, enforcing the size limit.

        Returns ``(size, sha256_digest)``.  Raises PayloadTooLarge or OSError.
        """
        digest = hashlib.sha256()
        size = 0
        transfer_encoding = self.headers.get("Transfer-Encoding", "") or ""
        content_length = self.headers.get("Content-Length")

        def pump(chunk: bytes, out) -> None:
            nonlocal size
            if not chunk:
                return
            size += len(chunk)
            if size > MAX_BODY:
                raise PayloadTooLarge()
            digest.update(chunk)
            out.write(chunk)

        with open(tmp_path, "wb") as out:
            if "chunked" in transfer_encoding.lower():
                while True:
                    line = self.rfile.readline(65536)
                    if not line:
                        raise OSError("connection closed before chunk header")
                    size_part = line.split(b";", 1)[0].strip()
                    try:
                        chunk_len = int(size_part, 16)
                    except ValueError as exc:
                        raise OSError("invalid chunk header") from exc
                    if chunk_len == 0:
                        while True:
                            trailer = self.rfile.readline(65536)
                            if trailer in (b"\r\n", b"\n", b""):
                                break
                        break
                    remaining = chunk_len
                    while remaining > 0:
                        chunk = self.rfile.read(min(remaining, 1 << 20))
                        if not chunk:
                            raise OSError("connection closed during chunk body")
                        pump(chunk, out)
                        remaining -= len(chunk)
                    terminator = self.rfile.read(2)
                    if terminator and not terminator.endswith(b"\n"):
                        raise OSError("bad chunk terminator")
            elif content_length is not None:
                try:
                    declared = int(content_length)
                except ValueError as exc:
                    raise OSError("invalid Content-Length") from exc
                if declared < 0:
                    raise OSError("invalid Content-Length")
                if declared > MAX_BODY:
                    raise PayloadTooLarge()
                remaining = declared
                while remaining > 0:
                    chunk = self.rfile.read(min(remaining, 1 << 20))
                    if not chunk:
                        raise OSError("connection closed before full body")
                    pump(chunk, out)
                    remaining -= len(chunk)
            else:
                # No framing: read until the peer closes; the connection then
                # cannot be reused.  Our own client always sends a length.
                self.close_connection = True
                while True:
                    chunk = self.rfile.read(1 << 20)
                    if not chunk:
                        break
                    pump(chunk, out)
            out.flush()
            os.fsync(out.fileno())
        return size, digest.digest()

    @staticmethod
    def _same_content(tmp_path: Path, target: Path, expected_size: int) -> bool:
        try:
            if tmp_path.stat().st_size != expected_size:
                return False
            with open(tmp_path, "rb") as a, open(target, "rb") as b:
                while True:
                    ca = a.read(1 << 20)
                    cb = b.read(1 << 20)
                    if ca != cb:
                        return False
                    if not ca:
                        return True
        except OSError:
            return False

    # --------------------------------------------------------------- routes

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        parsed = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(parsed.path)
        if path == "/blobs":
            self._serve_blob_list()
            return

        prefix = "/blobs/"
        if not path.startswith(prefix):
            self._reply_json(404, {"error": "not found"})
            return
        rest = path[len(prefix):]
        # Private one-request batched block protocol used by blobqueue's
        # verifiable range reads: /blobs/<key>/blocks?indices=0,3,7.
        if rest.endswith("/blocks"):
            key = rest[: -len("/blocks")]
            if "/" in key or not BLOB_KEY_RE.fullmatch(key):
                self._reply_json(400, {"error": "invalid blob key"})
                return
            self._serve_blocks(key, urllib.parse.parse_qs(parsed.query))
            return
        if not rest or "/" in rest or not BLOB_KEY_RE.fullmatch(rest):
            self._reply_json(400, {"error": "invalid blob key"})
            return
        self._serve_blob_get(rest)

    def _serve_blob_list(self) -> None:
        directory: Path = self.server.blob_dir
        keys = []
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    try:
                        if not BLOB_KEY_RE.fullmatch(entry.name):
                            continue
                        st = entry.stat(follow_symlinks=False)
                        if stat.S_ISREG(st.st_mode):
                            keys.append(entry.name)
                    except OSError:
                        continue
        except FileNotFoundError:
            directory.mkdir(parents=True, exist_ok=True)
            keys = []
        keys.sort()
        self._reply_json(200, keys)

    def _parse_single_range(self, size: int):
        """Parse one standard ``Range: bytes=...`` header.

        Returns ``None`` when no Range header is present (serve the whole
        blob), or an inclusive ``(start, end)`` pair already clamped to the
        file.  Raises :class:`RangeNotSatisfiable` for a syntactically valid
        but unsatisfiable range (caller answers 416).  A malformed header is
        ignored per RFC 7233 and yields ``None``.
        """
        header = self.headers.get("Range")
        if header is None or header == "":
            return None
        match = re.fullmatch(r"\s*bytes\s*=\s*([^,;]+?)\s*", header)
        if match is None:
            # Unknown unit or a multi-range request: this service implements
            # the standard single-range form; ignore unsupported syntax.
            return None
        spec = match.group(1).strip()
        try:
            if spec.startswith("-"):
                suffix = int(spec[1:])
                if suffix <= 0:
                    raise RangeNotSatisfiable()
                start = max(0, size - suffix)
                end = size - 1
            elif spec.endswith("-"):
                start = int(spec[:-1])
                end = size - 1
            elif "-" in spec:
                start_text, end_text = spec.split("-", 1)
                start = int(start_text)
                end = int(end_text)
            else:
                return None
        except ValueError:
            return None

        if start < 0 or end < 0 or start > end or start >= size:
            raise RangeNotSatisfiable()
        # An end beyond EOF is clamped to the final byte (closed interval).
        if end >= size:
            end = size - 1
        return start, end

    def _reply_range_not_satisfiable(self, size: int, key: str) -> None:
        try:
            body = json.dumps(
                {"error": "range not satisfiable", "key": key, "size": size},
                separators=(",", ":"),
            ).encode("utf-8")
            self.send_response(416)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Range", f"bytes */{size}")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except OSError:
            self.close_connection = True

    def _serve_blob_get(self, key: str) -> None:
        directory: Path = self.server.blob_dir
        target = directory / key
        try:
            try:
                stream = open(target, "rb")
            except FileNotFoundError:
                self._reply_json(404, {"error": "blob not found", "key": key})
                return
            with stream:
                st = os.fstat(stream.fileno())
                if not stat.S_ISREG(st.st_mode):
                    self._reply_json(404, {"error": "blob not found", "key": key})
                    return
                size = st.st_size
                try:
                    rng = self._parse_single_range(size)
                except RangeNotSatisfiable:
                    self._reply_range_not_satisfiable(size, key)
                    return

                if rng is None:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Accept-Ranges", "bytes")
                    self.send_header("Content-Length", str(size))
                    self.send_header("X-Blob-Key", key)
                    self.end_headers()
                    shutil.copyfileobj(stream, self.wfile, length=1 << 20)
                    return

                start, end = rng
                length = end - start + 1  # closed interval
                self.send_response(206)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
                self.send_header("Content-Length", str(length))
                self.send_header("X-Blob-Key", key)
                self.end_headers()
                if self.command == "HEAD":
                    return
                stream.seek(start)
                remaining = length
                while remaining > 0:
                    chunk = stream.read(min(1 << 20, remaining))
                    if not chunk:
                        raise OSError("blob ended before the requested range")
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except OSError as exc:
            self.log_message("GET %s failed: %s", key, exc)
            self.close_connection = True

    def _serve_blocks(self, key: str, query: dict) -> None:
        """Serve several aligned 64 KiB blocks in one response.

        The body is the requested blocks' current bytes concatenated in the
        order of the sorted unique ``indices`` query parameter; block lengths
        follow from the file size exactly like the library's block scheme.
        """
        raw_indices = query.get("indices", [""])[0]
        try:
            indices = sorted({int(part) for part in raw_indices.split(",") if part != ""})
        except ValueError:
            self._reply_json(400, {"error": "invalid block indices", "key": key})
            return
        if not indices or len(indices) > MAX_BLOCK_INDICES_PER_REQUEST:
            self._reply_json(400, {"error": "invalid block indices", "key": key})
            return

        target = self.server.blob_dir / key
        try:
            try:
                stream = open(target, "rb")
            except FileNotFoundError:
                self._reply_json(404, {"error": "blob not found", "key": key})
                return
            with stream:
                st = os.fstat(stream.fileno())
                if not stat.S_ISREG(st.st_mode):
                    self._reply_json(404, {"error": "blob not found", "key": key})
                    return
                size = st.st_size
                block_count = (size + RANGE_BLOCK_SIZE - 1) // RANGE_BLOCK_SIZE
                for block_index in indices:
                    if block_index < 0 or block_index >= block_count:
                        self._reply_range_not_satisfiable(size, key)
                        return
                total_length = sum(
                    min(RANGE_BLOCK_SIZE, size - block_index * RANGE_BLOCK_SIZE)
                    for block_index in indices
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("X-Blob-Key", key)
                self.send_header("X-Block-Protocol", "blobqueue-blocks-v1")
                self.send_header("X-Block-Count", str(len(indices)))
                self.send_header("Content-Length", str(total_length))
                self.end_headers()
                for block_index in indices:
                    block_start = block_index * RANGE_BLOCK_SIZE
                    block_length = min(
                        RANGE_BLOCK_SIZE, size - block_start
                    )
                    stream.seek(block_start)
                    remaining = block_length
                    while remaining > 0:
                        chunk = stream.read(min(1 << 20, remaining))
                        if not chunk:
                            raise OSError("blob ended before requested block")
                        self.wfile.write(chunk)
                        remaining -= len(chunk)
        except OSError as exc:
            self.log_message("GET blocks %s failed: %s", key, exc)
            self.close_connection = True

    def do_PUT(self) -> None:  # noqa: N802 - http.server API
        key = self._route_key()
        if key is None:
            return
        if not BLOB_KEY_RE.fullmatch(key):
            self._reply_json(400, {"error": "invalid blob key"})
            return

        content_length = self.headers.get("Content-Length")
        if content_length is not None:
            try:
                if int(content_length) > MAX_BODY:
                    self.close_connection = True
                    self._reply_json(413, {"error": "payload exceeds 16 MiB"})
                    return
            except ValueError:
                self._reply_json(400, {"error": "invalid Content-Length"})
                return

        tmp_path = self.server.next_temp_name()
        try:
            size, _digest = self._spool_body(tmp_path)
            if size > MAX_BODY:
                raise PayloadTooLarge()

            server: BlobServiceServer = self.server
            target = server.blob_dir / key
            with server.commit_lock:
                if target.exists():
                    if self._same_content(tmp_path, target, size):
                        tmp_path.unlink(missing_ok=True)
                        self._reply_empty(204)
                        return
                    tmp_path.unlink(missing_ok=True)
                    self._reply_json(
                        409,
                        {"error": "key already bound to different content", "key": key},
                    )
                    return
                # Capacity target is MAX_BLOBS finalized payloads; the design
                # (one directory entry per key, no per-key in-memory state)
                # supports it without a per-upload O(n) count.
                os.replace(tmp_path, target)
                _fsync_directory(server.blob_dir)
            self._reply_empty(204)
        except PayloadTooLarge:
            tmp_path.unlink(missing_ok=True)
            self.close_connection = True
            self._reply_json(413, {"error": "payload exceeds 16 MiB"})
        except OSError as exc:
            tmp_path.unlink(missing_ok=True)
            # A disconnected half upload must leave no trace under the key.
            self.log_message("PUT %s aborted: %s", key, exc)
            self._reply_json(500, {"error": "upload failed"})

    def do_DELETE(self) -> None:  # noqa: N802 - http.server API
        key = self._route_key()
        if key is None:
            return
        if not BLOB_KEY_RE.fullmatch(key):
            self._reply_json(400, {"error": "invalid blob key"})
            return
        target = self.server.blob_dir / key
        try:
            with self.server.commit_lock:
                try:
                    os.unlink(target)
                except FileNotFoundError:
                    self._reply_json(404, {"error": "blob not found", "key": key})
                    return
                _fsync_directory(self.server.blob_dir)
            self._reply_empty(204)
        except OSError as exc:
            self.log_message("DELETE %s failed: %s", key, exc)
            self._reply_json(500, {"error": "delete failed"})


def build_server(directory, port: int, host: str = "127.0.0.1") -> BlobServiceServer:
    """Create (but do not serve) a server; useful for in-process tests."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    cleanup_stale_temps(directory)
    return BlobServiceServer((host, int(port)), directory)


def serve(directory, port: int, host: str = "127.0.0.1") -> int:
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    cleanup_stale_temps(directory)
    lock_handle = acquire_directory_lock(directory)
    server = BlobServiceServer((host, int(port)), directory)

    def _shutdown(_signum, _frame):
        threading.Thread(target=server.shutdown, daemon=True).start()

    previous_term = signal.signal(signal.SIGTERM, _shutdown)
    previous_int = signal.signal(signal.SIGINT, _shutdown)
    actual_port = server.server_address[1]
    print(
        f"blobservice listening on http://{host}:{actual_port} "
        f"dir={directory.resolve()}",
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_int)
        server.server_close()
        try:
            lock_handle.close()
        except OSError:
            pass
    return 0


def main(argv=None) -> int:
    if argv is None:
        argv = sys.argv[1:]
    if len(argv) == 1 and argv[0] in ("-h", "--help"):
        print("usage: python3 -m blobservice DIR PORT", file=sys.stderr)
        return 0
    if len(argv) != 2:
        print("usage: python3 -m blobservice DIR PORT", file=sys.stderr)
        return 2
    directory, port_text = argv
    try:
        port = int(port_text)
    except ValueError:
        print(f"invalid PORT: {port_text!r}", file=sys.stderr)
        return 2
    if not 0 <= port <= 65535:
        print(f"PORT out of range: {port}", file=sys.stderr)
        return 2
    try:
        return serve(directory, port)
    except OSError as exc:
        print(f"blobservice failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
