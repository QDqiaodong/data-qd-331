"""Independent HTTP payload service for the blob queue.

Run with::

    python3 -m blobservice DIR PORT

The service binds to loopback only and stores every finalized payload as
``<DIR>/<32 lowercase hex>.blob``.  Uploads are spooled to a hidden
temporary file and atomically renamed into place, so a disconnected half
upload never appears under its final key.  Only the Python standard library
is used.

Online storage evacuation
-------------------------

:meth:`BlobServiceServer.evacuate` moves a live library to another exclusive
directory (optionally on another filesystem) while every HTTP route keeps
working.  Each key is copied, fully re-read and byte-verified on the target,
and only then does the target copy take part in serving it; foreground
writes and deletes are mirrored onto the target under the same commit lock.
A crash leaves the old directory fully authoritative, so a service restarted
on the old directory immediately serves every confirmed write and delete
without rerunning anything; the same target can be passed to ``evacuate``
again to resume.  On success the new directory alone is a complete library
and the old directory may be unmounted immediately.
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
import time
import urllib.parse
import uuid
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

# Evacuation bookkeeping (all hidden, so a fresh library only ever exposes
# finalized ``*.blob`` keys on either directory).
_EVAC_STATE_DIR = ".blobservice-evac"
_EVAC_JOURNAL = "journal.jsonl"
_EVAC_SOURCE_POINTER = ".blobservice-evac.json"
_EVAC_STAGE_PREFIX = ".evac-"
_EVAC_STAGE_SUFFIX = ".part"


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
    """Remove upload/evacuation spool files left by a killed service."""
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        return
    for name in names:
        if (name.startswith(_TEMP_PREFIX) and name.endswith(_TEMP_SUFFIX)) or (
            name.startswith(_EVAC_STAGE_PREFIX) and name.endswith(_EVAC_STAGE_SUFFIX)
        ):
            try:
                (directory / name).unlink()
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


class _Evacuation:
    """One evacuation's live state; a single instance runs per server.

    States (``self.state``):

    * ``copying``  - background pass is running (or paused in a callback);
    * ``complete`` - cutover finished, :meth:`evacuate` may return the target;
    * ``failed``   - an I/O failure or callback error aborted this attempt.

    The target holds an append-only durable journal so a killed process can
    resume against the same target.  A key only becomes *promoted* (served
    from the target) after a full target-side verification; promotion is
    demoted again if the attempt fails, leaving the source fully in charge.
    """

    def __init__(self, server: "BlobServiceServer", source: Path, target: Path,
                 state_dir: Path, after_copy, source_id: str, new: bool):
        self.server = server
        self.source = Path(source)
        self.target = Path(target)
        self.state_dir = Path(state_dir)
        self.after_copy = after_copy
        self.source_id = source_id
        # Keys whose target replica has been verified and currently takes
        # part in serving. Guarded by server.commit_lock.
        self.promoted: set[str] = set()
        # All keys with a durably recorded verified replica on the target.
        self.replicated: set[str] = set()
        # Keys already confirmed deleted (foreground delete or a source scan
        # finding the key gone): they must never reappear on the target.
        self.deleted: set[str] = set()
        self.state = "copying"
        self.error: BaseException | None = None
        self.thread: threading.Thread | None = None
        # Wakes the background pass promptly after foreground mutations.
        self.wakeup = threading.Event()
        # Number of foreground mirror tasks currently copying bodies; the
        # cutover waits for all of them so no late mirror races the switch.
        self.inflight_mirrors = 0
        self.inflight_lock = threading.Lock()
        self.inflight_zero = threading.Condition(self.inflight_lock)
        self._journal_path = self.state_dir / _EVAC_JOURNAL
        if new:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            # Start a fresh journal; any stale entries belong to a previous
            # target incarnation (an empty-on-first-use directory normally
            # has none).
            with open(self._journal_path, "wb"):
                pass
            _fsync_directory(self.state_dir)
        else:
            self._replay_journal()
        self._cleanup_stages()

    def _cleanup_stages(self) -> None:
        """Drop spool files a killed evacuation left in the target."""
        try:
            names = os.listdir(self.target)
        except FileNotFoundError:
            return
        for name in names:
            if name.startswith(_EVAC_STAGE_PREFIX) and name.endswith(_EVAC_STAGE_SUFFIX):
                try:
                    (self.target / name).unlink()
                except OSError:
                    pass

    # ------------------------------------------------------------- journal
    def _append_journal(self, event: dict) -> None:
        line = json.dumps(event, separators=(",", ":")).encode("utf-8") + b"\n"
        with open(self._journal_path, "ab") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def _replay_journal(self) -> None:
        try:
            with open(self._journal_path, "rb") as handle:
                for raw in handle:
                    raw = raw.strip()
                    if not raw:
                        continue
                    try:
                        event = json.loads(raw.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        continue
                    kind = event.get("event")
                    key = event.get("key")
                    if not isinstance(key, str) or not BLOB_KEY_RE.fullmatch(key):
                        continue
                    if kind == "replicated":
                        self.replicated.add(key)
                        self.deleted.discard(key)
                    elif kind == "deleted":
                        self.deleted.add(key)
                        self.replicated.discard(key)
                    elif kind == "complete":
                        # A complete marker means the source pointer's run
                        # was interrupted after cutover; treat as a finished
                        # evacuation rather than a resumable one.
                        self.state = "complete"
        except FileNotFoundError:
            pass

    # ------------------------------------------------------- target staging
    def stage_path(self, key: str) -> Path:
        # A per-object monotonic counter keeps concurrent foreground mirrors
        # of the same key from sharing one staging name.
        token = self.server.next_stage_counter()
        return self.target / (
            f"{_EVAC_STAGE_PREFIX}{os.getpid()}-{threading.get_ident()}-{token}-{key}"
            f"{_EVAC_STAGE_SUFFIX}"
        )

    def target_blob(self, key: str) -> Path:
        return self.target / key

    # ------------------------------------------------------------- copying
    def _copy_and_verify(self, key: str, stage: Path) -> None:
        """Stream ``key`` from source to ``stage`` and fully verify it.

        Raises OSError on any I/O failure or a byte mismatch: an unverified
        target copy never replaces the source.
        """
        source_path = self.source / key
        with open(source_path, "rb") as src, open(stage, "wb") as dst:
            shutil.copyfileobj(src, dst, length=1 << 20)
            dst.flush()
            os.fsync(dst.fileno())
        # Re-read both files from disk and compare every byte, including
        # size, so truncation or silent corruption is detected here.
        with open(source_path, "rb") as src, open(stage, "rb") as dst:
            while True:
                chunk_src = src.read(1 << 20)
                chunk_dst = dst.read(1 << 20)
                if chunk_src != chunk_dst:
                    raise OSError(f"evacuation copy of {key} failed verification")
                if not chunk_src:
                    break

    def _migrate_one(self, key: str) -> str:
        """Copy/verify/callback/promote one key. Returns 'copied', 'gone' or 'same'."""
        server = self.server
        stage = self.stage_path(key)
        try:
            # No lock across the body copy: HTTP reads and writes of every
            # key (including this one) keep progressing while the bytes move.
            self._copy_and_verify(key, stage)
            with server.commit_lock:
                # The live source directory is authoritative: only a key that
                # is actually gone stays a tombstone. A stale journal
                # tombstone for a key rewritten afterwards is ignored.
                if not (self.source / key).is_file():
                    # Deleted while the copy was in flight: the verified
                    # stage must never become a blob and the key stays dead.
                    raise _KeyGone(key)
                final = self.target_blob(key)
                already_promoted = key in self.promoted
                if final.is_file():
                    # A foreground write or an earlier attempt already
                    # installed a verified target blob; keep it when
                    # identical, otherwise replace it with the fresh copy.
                    if _files_equal(stage, final):
                        stage.unlink(missing_ok=True)
                        stage = None
                    else:
                        final.unlink()
                        os.replace(stage, final)
                        stage = None
                        already_promoted = False
                else:
                    os.replace(stage, final)
                    stage = None
                # The atomic rename makes the replica visible; the durable
                # journal write below (and the final cutover barrier) provide
                # crash durability, so no fsync is needed inside this lock.
                # The verified replica is on the target but deliberately not
                # promoted yet: it must not take part in serving until the
                # after_copy callback below has returned.
                self.replicated.add(key)
                self.deleted.discard(key)
            self._append_journal({"event": "replicated", "key": key})
            if self.after_copy is not None and not already_promoted:
                # No HTTP-blocking lock is held here. Foreground reads of the
                # key keep being served from the source; foreground writes
                # or deletes fence this promotion on resume/re-verification.
                self.after_copy(key)
            with server.commit_lock:
                if not (self.source / key).is_file():
                    raise _KeyGone(key)
                if not final.is_file() or not _files_equal(final, self.source / key):
                    # The source moved on while the callback was paused: the
                    # stale replica is discarded and a later sweep retries.
                    final.unlink(missing_ok=True)
                    self.replicated.discard(key)
                    return "gone"
                self.promoted.add(key)
            return "copied"
        except _KeyGone:
            if stage is not None:
                stage.unlink(missing_ok=True)
            with server.commit_lock:
                self.deleted.add(key)
                self.promoted.discard(key)
                self.replicated.discard(key)
            self._append_journal({"event": "deleted", "key": key})
            self._remove_target_blob(key)
            return "gone"
        except BaseException:
            if stage is not None:
                stage.unlink(missing_ok=True)
            raise

    def _remove_target_blob(self, key: str) -> None:
        # No fsync here: callers apply a single target-directory durability
        # barrier outside the commit lock after the serialized section.
        try:
            self.target_blob(key).unlink()
        except FileNotFoundError:
            return

    def _pass(self) -> bool:
        """One sweep over the source directory. True when nothing is pending."""
        server = self.server
        pending = []
        try:
            with os.scandir(self.source) as entries:
                for entry in entries:
                    if not BLOB_KEY_RE.fullmatch(entry.name):
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except FileNotFoundError:
                        continue
                    except OSError as exc:
                        raise OSError(f"evacuation cannot stat {entry.name}: {exc}") from exc
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    key = entry.name
                    with server.commit_lock:
                        if key in self.promoted:
                            continue
                    pending.append(key)
        except FileNotFoundError as exc:
            raise OSError(f"evacuation source directory vanished: {self.source}") from exc

        for key in pending:
            if self.state != "copying":
                return False
            try:
                self._migrate_one(key)
            except FileNotFoundError:
                # The key was deleted (or its directory entry vanished)
                # between the sweep and the copy: record the tombstone and
                # keep evacuating instead of failing the whole move.
                with server.commit_lock:
                    self.deleted.add(key)
                    self.promoted.discard(key)
                    self.replicated.discard(key)
                self._append_journal({"event": "deleted", "key": key})
                self._remove_target_blob(key)
            self.wakeup.clear()

        tombstones = []
        with server.commit_lock:
            # Keys replicated earlier but since deleted from the source must
            # not survive into the final target.
            for key in sorted(self.replicated):
                if key in self.deleted:
                    continue
                if not (self.source / key).is_file():
                    self.deleted.add(key)
                    self.promoted.discard(key)
                    self.replicated.discard(key)
                    tombstones.append(key)
            source_keys = _list_blob_keys(self.source)
            done = all(key in self.promoted for key in source_keys)
        # Durable tombstones and target removals outside the commit lock.
        for key in tombstones:
            self._append_journal({"event": "deleted", "key": key})
            self._remove_target_blob(key)
        return done

    def run(self) -> None:
        try:
            idle_rounds = 0
            while self.state == "copying":
                settled = self._pass()
                if not settled:
                    idle_rounds = 0
                    continue
                # Two consecutive fully-settled sweeps bound the race with a
                # write landing just after a sweep; foreground writes also
                # wake us immediately.
                idle_rounds += 1
                if idle_rounds >= 2:
                    self._cutover()
                    return
                self.wakeup.wait(timeout=0.1)
                self.wakeup.clear()
        except BaseException as exc:  # recorded and surfaced via evacuate()
            self.fail(exc)

    def _verify_target_complete(self) -> None:
        """Re-verify every final target blob against the source before switch."""
        target_keys = _list_blob_keys(self.target)
        source_keys = _list_blob_keys(self.source)
        if sorted(target_keys) != sorted(source_keys):
            raise OSError(
                "evacuation target set does not match the live key set"
            )
        for key in target_keys:
            if not _files_equal(self.source / key, self.target / key):
                raise OSError(f"evacuation target replica of {key} is not intact")

    def _locked_final_check(self) -> None:
        """Cheap structural check for the final commit section.

        Every replica was already fully byte-verified before promotion, and
        foreground writes replace both directories atomically under this same
        lock (foreground deletes remove both). Hence inside the lock the two
        key sets matching in name and size is sufficient proof that the
        target is a complete, intact copy - no long full-body re-read is
        needed while HTTP writers wait.
        """
        source_keys = _list_blob_keys(self.source)
        target_keys = _list_blob_keys(self.target)
        if sorted(target_keys) != sorted(source_keys):
            raise OSError("evacuation target set does not match the live key set")
        for key in target_keys:
            try:
                if (self.source / key).stat().st_size != \
                        (self.target / key).stat().st_size:
                    raise OSError(
                        f"evacuation target replica of {key} changed at cutover"
                    )
            except FileNotFoundError as exc:
                raise OSError(f"evacuation lost replica of {key} at cutover") from exc

    def _drain_foreground_mirrors(self) -> None:
        """Wait for every post-commit foreground mirror to settle."""
        with self.inflight_lock:
            while self.inflight_mirrors > 0:
                self.inflight_zero.wait(timeout=0.5)

    def _cutover(self) -> None:
        server = self.server
        # Let foreground mirror tasks finish first so none can install a
        # replica concurrently with the final verification/switch.
        self._drain_foreground_mirrors()
        # Full byte verification without the commit lock first, so the final
        # locked section stays short even at the 100 000-object ceiling.
        self._verify_target_complete()
        with server.commit_lock:
            self._locked_final_check()
            server.blob_dir = self.target
            self.state = "complete"
        # Persist every target-directory rename before declaring completion,
        # then record the durable marker and update the source pointer.
        _fsync_directory(self.target)
        self._append_journal({"event": "complete"})
        self._write_pointer(complete=True)

    def fail(self, exc: BaseException) -> None:
        """Abort the attempt: demote promoted keys, keep the source serving."""
        with self.server.commit_lock:
            if self.state != "copying":
                return
            self.state = "failed"
            self.error = exc
            self.promoted.clear()

    # ----------------------------------------------------------- pointers
    def _write_pointer(self, complete: bool) -> None:
        payload = {
            "format": "blobservice-evac-pointer-v1",
            "source_id": self.source_id,
            "target": str(self.target.resolve()),
            "state": "complete" if complete else "copying",
        }
        pointer = self.source / _EVAC_SOURCE_POINTER
        tmp = self.source / (
            f"{_EVAC_STAGE_PREFIX}pointer-{os.getpid()}-{threading.get_ident()}"
            f"{_EVAC_STAGE_SUFFIX}"
        )
        with open(tmp, "wb") as handle:
            handle.write(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, pointer)
        _fsync_directory(self.source)


class _KeyGone(Exception):
    """Internal: a key disappeared (deleted) while being migrated."""


def _list_blob_keys(directory: Path) -> list[str]:
    keys = []
    with os.scandir(directory) as entries:
        for entry in entries:
            if BLOB_KEY_RE.fullmatch(entry.name):
                keys.append(entry.name)
    return keys


def _files_equal(a: Path, b: Path) -> bool:
    """Byte-for-byte equality of two regular files; OSError means not equal."""
    try:
        if a.stat().st_size != b.stat().st_size:
            return False
        with open(a, "rb") as fa, open(b, "rb") as fb:
            while True:
                ca = fa.read(1 << 20)
                cb = fb.read(1 << 20)
                if ca != cb:
                    return False
                if not ca:
                    return True
    except OSError:
        return False


class BlobServiceServer(ThreadingHTTPServer):
    """Threaded loopback server owning one exclusive blob directory."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address, blob_dir: Path):
        self.blob_dir = Path(blob_dir)
        # Serializes the compare-and-commit section of PUT/DELETE and the
        # evacuation promotion/cutover sections so concurrent writers cannot
        # observe a half-committed namespace. Never held across body I/O or
        # the after_copy callback.
        self.commit_lock = threading.Lock()
        self._temp_counter = 0
        self._temp_counter_lock = threading.Lock()
        self._stage_counter = 0
        self._stage_counter_lock = threading.Lock()
        # The active evacuation, if any; None while serving a single dir.
        self.evacuation: _Evacuation | None = None
        self._evac_lock = threading.Lock()
        self._source_id = uuid.uuid4().hex
        super().__init__(server_address, BlobServiceHandler)

    def next_temp_name(self) -> Path:
        with self._temp_counter_lock:
            self._temp_counter += 1
            counter = self._temp_counter
        return self.blob_dir / (
            f"{_TEMP_PREFIX}{os.getpid()}-{threading.get_ident()}-{counter}{_TEMP_SUFFIX}"
        )

    def next_stage_counter(self) -> int:
        with self._stage_counter_lock:
            self._stage_counter += 1
            return self._stage_counter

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

    def active_evacuation(self) -> "_Evacuation | None":
        """The in-flight evacuation, or None once finished/failed/inactive."""
        evacuation = self.evacuation
        if evacuation is not None and evacuation.state == "copying":
            return evacuation
        return None

    # ---------------------------------------------------------- evacuation
    @staticmethod
    def _target_marks_complete(target: Path) -> bool:
        """True when ``target`` holds a durable completed-evacuation marker."""
        journal = target / _EVAC_STATE_DIR / _EVAC_JOURNAL
        try:
            with open(journal, "rb") as handle:
                for raw in handle:
                    if b'"event":"complete"' in raw:
                        return True
        except OSError:
            return False
        return False

    def _resume_evacuation(self) -> None:
        """Resume an evacuation recorded by a previously killed process."""
        pointer_path = self.blob_dir / _EVAC_SOURCE_POINTER
        try:
            raw = pointer_path.read_bytes()
        except FileNotFoundError:
            return
        try:
            pointer = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise OSError(f"invalid evacuation pointer in {self.blob_dir}") from exc
        target = Path(pointer["target"])
        source_id = pointer["source_id"]
        state_dir = target / _EVAC_STATE_DIR
        evacuation = _Evacuation(
            self, self.blob_dir, target, state_dir,
            after_copy=None, source_id=source_id, new=False,
        )
        if evacuation.state == "complete":
            # The previous process finished the cutover: the target is now
            # the authoritative library directory.
            self.blob_dir = target
            return
        self.evacuation = evacuation
        evacuation.thread = threading.Thread(
            target=evacuation.run, name="blobservice-evac", daemon=True
        )
        evacuation.thread.start()

    def evacuate(self, target, after_copy=None):
        """Evacuate every live payload to ``target`` while serving traffic.

        ``target`` is another existing, empty-on-first-use, exclusive
        directory (a different filesystem is fine). At most one evacuation
        runs at a time: a different target, or a second concurrent attempt,
        raises ``ValueError``; the same target resumes an interrupted attempt
        and, when already finished, simply returns its :class:`Path`.

        Each key is copied, fully re-read and byte-verified on the target
        before the replica takes part in serving. Foreground writes and
        deletes are mirrored onto the target under the commit lock, so
        deleted keys never resurrect and a same-key rewrite always wins over
        a stale background copy. ``after_copy(key)``, when given, is invoked
        after a background copy of ``key`` is fully verified and before any
        reliance on it, without holding a lock that blocks HTTP traffic.

        On success the target alone is a complete library (the running
        server has switched to it and the source directory is no longer
        needed) and its ``Path`` is returned. I/O or callback failures raise
        ``OSError`` with every successful HTTP operation preserved; the same
        target can be retried.
        """
        if after_copy is not None and not callable(after_copy):
            raise ValueError("after_copy must be callable or None")
        target = Path(target)
        if not target.exists() or not target.is_dir():
            raise ValueError("evacuation target must be an existing directory")
        try:
            same_target = target.resolve() == self.blob_dir.resolve()
        except OSError:
            same_target = False
        if same_target:
            # A completed evacuation leaves its durable "complete" marker in
            # the target's own state directory (the old source disk may
            # already be gone); retrying that target just reports success.
            if self._target_marks_complete(target):
                return Path(target)
            raise ValueError("evacuation target must differ from the live directory")

        thread = None
        with self._evac_lock:
            active = self.evacuation
            if active is not None and active.state == "copying":
                try:
                    is_same = target.resolve() == active.target.resolve()
                except OSError:
                    is_same = False
                if not is_same:
                    raise ValueError("an evacuation to another target is already running")
                # Join the in-flight attempt (or an auto-resumed one) instead
                # of starting a second evacuation.
                thread = active.thread
            elif active is not None and active.state == "complete":
                try:
                    is_same = target.resolve() == active.target.resolve()
                except OSError:
                    is_same = False
                if is_same:
                    return active.target
            if thread is None:
                # A previous process may have already finished this target.
                pointer_path = self.blob_dir / _EVAC_SOURCE_POINTER
                if pointer_path.exists():
                    try:
                        pointer = json.loads(
                            pointer_path.read_bytes().decode("utf-8")
                        )
                    except (ValueError, UnicodeDecodeError) as exc:
                        raise OSError("invalid evacuation pointer") from exc
                    if pointer.get("state") == "complete" \
                            and Path(pointer["target"]) == target.resolve():
                        self.blob_dir = target
                        return target
                # No live evacuation: start (or resume via the target
                # journal) the attempt.
                thread = self._start_evacuation(target, after_copy)

        if thread is not None and thread is not threading.current_thread():
            while thread.is_alive():
                thread.join(timeout=0.5)
        if thread is None:
            # _start_evacuation found a durable completed marker and switched
            # this server onto the target directly.
            return target
        with self._evac_lock:
            finished = self.evacuation
            if finished is not None and finished.state == "failed":
                # I/O and callback failures surface as OSError; any other
                # unexpected error is re-raised wrapped as OSError as well.
                if isinstance(finished.error, OSError):
                    raise finished.error
                raise OSError(str(finished.error)) from finished.error
            if finished is not None and finished.state == "complete":
                return finished.target
            return target

    def _start_evacuation(self, target: Path, after_copy):
        """Validate the target and launch (or resume) one evacuation."""
        pointer_path = self.blob_dir / _EVAC_SOURCE_POINTER
        existing: dict | None = None
        if pointer_path.exists():
            try:
                existing = json.loads(pointer_path.read_bytes().decode("utf-8"))
            except (ValueError, UnicodeDecodeError) as exc:
                raise OSError("invalid evacuation pointer in live directory") from exc

        state_dir = target / _EVAC_STATE_DIR
        try:
            target_resolved = target.resolve()
        except OSError as exc:
            raise OSError(f"evacuation target is unusable: {exc}") from exc
        if existing is not None and Path(existing["target"]) == target_resolved \
                and state_dir.is_dir():
            # Resume the same target after an interruption.
            evacuation = _Evacuation(
                self, self.blob_dir, target, state_dir, after_copy,
                source_id=existing["source_id"], new=False,
            )
            if evacuation.state == "complete":
                self.blob_dir = target
                return None
        else:
            # First use of this target: it must be empty.
            try:
                entries = os.listdir(target)
            except OSError as exc:
                raise OSError(f"evacuation target is unusable: {exc}") from exc
            if entries:
                raise ValueError("evacuation target must be empty on first use")
            evacuation = _Evacuation(
                self, self.blob_dir, target, state_dir, after_copy,
                source_id=self._source_id, new=True,
            )
            evacuation._write_pointer(complete=False)

        self.evacuation = evacuation
        thread = threading.Thread(
            target=evacuation.run, name="blobservice-evac", daemon=True
        )
        evacuation.thread = thread
        thread.start()
        return thread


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
                    if terminator and not terminator.endswith("\n"):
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

    # --------------------------------------------------------- evac helpers

    def _read_path(self, key: str) -> Path:
        """Resolve the authoritative file for a GET while an evacuation runs.

        Promoted keys are read from the verified target replica; everything
        else stays on the source. The resolution is re-checked once if the
        key's promotion state changes between the check and the open, so a
        reader always gets one complete version.
        """
        server: BlobServiceServer = self.server
        evacuation = server.active_evacuation()
        if evacuation is None:
            return server.blob_dir / key
        with server.commit_lock:
            promoted = key in evacuation.promoted
        path = (evacuation.target if promoted else evacuation.source) / key
        if path.is_file():
            return path
        # Promotion may have flipped (failure demotion, or a just-finished
        # promotion): resolve once more against the current state.
        with server.commit_lock:
            evacuation = server.active_evacuation()
            if evacuation is None:
                return server.blob_dir / key
            promoted = key in evacuation.promoted
        return (evacuation.target if promoted else evacuation.source) / key

    def _stage_target_copy(self, evacuation: "_Evacuation", body_path: Path,
                           key: str, size: int) -> Path:
        """Copy/verify a foreground body onto an evacuation target stage.

        Deliberately runs *outside* the commit lock so a cross-filesystem
        body copy never blocks unrelated HTTP operations; the staged file is
        only installed (and the key promoted) afterwards under the lock in
        :meth:`_install_target_copy`.
        """
        stage = evacuation.stage_path(key)
        mirror_sleep = getattr(self.server, "test_mirror_sleep", 0.0)
        with open(body_path, "rb") as src, open(stage, "wb") as dst:
            shutil.copyfileobj(src, dst, length=1 << 20)
            dst.flush()
            os.fsync(dst.fileno())
        if mirror_sleep:
            # Test-only throttle for proving the copy holds no commit lock.
            time.sleep(mirror_sleep)
        if stage.stat().st_size != size or not _files_equal(stage, body_path):
            stage.unlink(missing_ok=True)
            raise OSError(f"evacuation target mirror of {key} failed verification")
        return stage

    def _install_target_copy(self, evacuation: "_Evacuation", key: str,
                             stage: Path, source_path: Path) -> bool:
        """Commit a staged foreground mirror under the commit lock.

        Returns False when the source moved on concurrently (delete or a
        newer rewrite): the stale stage is discarded and the winning
        operation's own mirror is authoritative. Never raises for a benign
        race; only real target I/O failures raise OSError.
        """
        target_blob = evacuation.target_blob(key)
        if not source_path.is_file():
            stage.unlink(missing_ok=True)
            return False
        if target_blob.is_file() and _files_equal(target_blob, source_path):
            # Another foreground operation already installed the same bytes.
            stage.unlink(missing_ok=True)
            evacuation.promoted.add(key)
            evacuation.replicated.add(key)
            evacuation.deleted.discard(key)
            return True
        if not _files_equal(stage, source_path):
            # A newer write won; its own mirror handles the target.
            stage.unlink(missing_ok=True)
            return False
        target_blob.unlink(missing_ok=True)
        os.replace(stage, target_blob)
        evacuation.promoted.add(key)
        evacuation.replicated.add(key)
        evacuation.deleted.discard(key)
        return True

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
        target = self._read_path(key)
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

        target = self._read_path(key)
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

        server: BlobServiceServer = self.server
        tmp_path = server.next_temp_name()
        try:
            size, _digest = self._spool_body(tmp_path)
            if size > MAX_BODY:
                raise PayloadTooLarge()

            # The short, serialized commit section only judges the key and
            # performs an atomic rename - never body I/O. Any evacuation
            # mirroring is done afterwards, outside the lock.
            needs_mirror = False
            with server.commit_lock:
                evacuation = server.active_evacuation()
                target = server.blob_dir / key
                if target.exists():
                    if not self._same_content(tmp_path, target, size):
                        tmp_path.unlink(missing_ok=True)
                        self._reply_json(
                            409,
                            {"error": "key already bound to different content", "key": key},
                        )
                        return
                    # Same-content retry (204). Mirror only while an
                    # evacuation is active and the target lacks this replica.
                    if evacuation is not None and key not in evacuation.promoted:
                        needs_mirror = True
                    tmp_path.unlink(missing_ok=True)
                else:
                    # Capacity target is MAX_BLOBS finalized payloads; the
                    # design (one directory entry per key, no per-key in-memory
                    # state) supports it without a per-upload O(n) count.
                    os.replace(tmp_path, target)
                    tmp_path = None
                    if evacuation is not None:
                        needs_mirror = True
                        evacuation.wakeup.set()
            # Durability barrier outside the lock; the rename is already
            # atomically visible to every reader.
            _fsync_directory(server.blob_dir)

            if needs_mirror:
                # Re-resolve under no assumption the evacuation still exists;
                # the spawn itself is ordered before any cutover drain via the
                # in-flight counter.
                evacuation = server.active_evacuation()
                if evacuation is not None:
                    # The HTTP operation is complete at this point; the
                    # lock-free cross-filesystem mirror continues in a
                    # background task so it can never block this or any other
                    # HTTP request. A version fence at install time discards
                    # the mirror if the key was deleted or rewritten while the
                    # body copied, so foreground operations always win.
                    self._spawn_background_mirror(evacuation, key, size)
            self._reply_empty(204)
        except PayloadTooLarge:
            tmp_path.unlink(missing_ok=True)
            self.close_connection = True
            self._reply_json(413, {"error": "payload exceeds 16 MiB"})
        except OSError as exc:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            # A disconnected half upload must leave no trace under the key.
            self.log_message("PUT %s aborted: %s", key, exc)
            self._reply_json(500, {"error": "upload failed"})
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

    def _spawn_background_mirror(self, evacuation: "_Evacuation", key: str,
                                 size: int) -> None:
        """Mirror one just-committed blob without delaying its HTTP answer."""
        with evacuation.inflight_lock:
            evacuation.inflight_mirrors += 1

        def work():
            try:
                self._mirror_after_commit(evacuation, key, size)
            except OSError as exc:
                # The source stays authoritative; the evacuation sweep (or an
                # evacuate retry) re-copies this key. Do not fail the whole
                # move for one background mirror hiccup.
                self.log_message("background mirror of %s failed: %s", key, exc)
            finally:
                with evacuation.inflight_lock:
                    evacuation.inflight_mirrors -= 1
                    if evacuation.inflight_mirrors == 0:
                        evacuation.inflight_zero.notify_all()

        threading.Thread(
            target=work, name=f"blobservice-mirror-{key[:8]}", daemon=True
        ).start()

    def _mirror_after_commit(self, evacuation: "_Evacuation", key: str,
                             size: int) -> None:
        """Copy a committed source blob onto the target without the lock.

        A version fence under the commit lock at install time discards the
        mirror if the key was deleted or rewritten while the body copied, so
        foreground operations always take precedence over a stale mirror.
        """
        if evacuation.state != "copying":
            return
        source_path = evacuation.source / key
        if not source_path.is_file():
            return
        stage = self._stage_target_copy(evacuation, source_path, key, size)
        try:
            with self.server.commit_lock:
                if evacuation.state != "copying":
                    stage.unlink(missing_ok=True)
                    return
                self._install_target_copy(evacuation, key, stage, source_path)
            _fsync_directory(evacuation.target)
        except OSError:
            stage.unlink(missing_ok=True)
            raise

    def do_DELETE(self) -> None:  # noqa: N802 - http.server API
        key = self._route_key()
        if key is None:
            return
        if not BLOB_KEY_RE.fullmatch(key):
            self._reply_json(400, {"error": "invalid blob key"})
            return
        server: BlobServiceServer = self.server
        target = server.blob_dir / key
        journal_event = False
        fsync_dirs = []
        target_dir = None
        try:
            with server.commit_lock:
                evacuation = server.active_evacuation()
                target = server.blob_dir / key
                try:
                    os.unlink(target)
                except FileNotFoundError:
                    self._reply_json(404, {"error": "blob not found", "key": key})
                    return
                fsync_dirs.append(server.blob_dir)
                if evacuation is not None:
                    # The delete is authoritative on both directories, so the
                    # key can never resurrect from a background replica.
                    evacuation.deleted.add(key)
                    evacuation.promoted.discard(key)
                    evacuation.replicated.discard(key)
                    evacuation._remove_target_blob(key)
                    evacuation.wakeup.set()
                    journal_event = True
                    target_dir = evacuation.target
            # Durability barriers and the tombstone journal run outside the
            # commit lock so their fsyncs never stall unrelated HTTP traffic.
            if target_dir is not None:
                fsync_dirs.append(target_dir)
            for directory in dict.fromkeys(fsync_dirs):
                _fsync_directory(directory)
            if journal_event:
                active = server.active_evacuation()
                if active is not None:
                    active._append_journal({"event": "deleted", "key": key})
            self._reply_empty(204)
        except OSError as exc:
            self.log_message("DELETE %s failed: %s", key, exc)
            self._reply_json(500, {"error": "delete failed"})


def build_server(directory, port: int, host: str = "127.0.0.1",
                 resume_evacuation: bool = True) -> BlobServiceServer:
    """Create (but do not serve) a server; useful for in-process tests.

    ``resume_evacuation=False`` starts the service strictly on ``directory``
    without picking up an evacuation recorded there, which lets an operator
    scenario restart on the old disk first and explicitly call
    :meth:`BlobServiceServer.evacuate` again afterwards.
    """
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    cleanup_stale_temps(directory)
    server = BlobServiceServer((host, int(port)), directory)
    if resume_evacuation:
        server._resume_evacuation()
    return server


def serve(directory, port: int, host: str = "127.0.0.1") -> int:
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    cleanup_stale_temps(directory)
    lock_handle = acquire_directory_lock(directory)
    server = BlobServiceServer((host, int(port)), directory)
    server._resume_evacuation()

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
