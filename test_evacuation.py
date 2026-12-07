"""Tests for online storage evacuation (BlobServiceServer.evacuate).

Covers the full contract: the happy path with a switched live directory,
single-flight/validation rules, resumability after failure, crash-safe
restart semantics, the non-blocking after_copy callback, delete/rewrite
fencing so stale replicas never win, GET/Range/block read consistency, and
the Mailbox sparse-range path surviving a move without rebuilding the
index. The real-subprocess kill/restart acceptance lives in
test_evacuation_acceptance.py.
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import Mailbox, RANGE_BLOCK_SIZE as B, request_blob_key
from blobservice.server import (
    _EVAC_SOURCE_POINTER,
    _EVAC_STATE_DIR,
    BLOB_KEY_RE,
    build_server,
)


def key_for(seed: str) -> str:
    return request_blob_key(seed)


class HttpSession:
    def __init__(self, port: int):
        self.port = port
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _conn(self):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)

    def put(self, key: str, body: bytes):
        conn = self._conn()
        conn.request("PUT", f"/blobs/{key}", body=body,
                     headers={"Content-Type": "application/octet-stream"})
        resp = conn.getresponse()
        status = resp.status
        resp.read()
        conn.close()
        return status

    def get(self, key: str, headers=None):
        conn = self._conn()
        conn.request("GET", f"/blobs/{key}", headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
        result = status, data, resp
        conn.close()
        return result

    def delete(self, key: str):
        conn = self._conn()
        conn.request("DELETE", f"/blobs/{key}")
        resp = conn.getresponse()
        status = resp.status
        resp.read()
        conn.close()
        return status

    def list(self):
        conn = self._conn()
        conn.request("GET", "/blobs")
        resp = conn.getresponse()
        data = json.loads(resp.read().decode("utf-8"))
        conn.close()
        return data

    def blocks(self, key: str, indices):
        raw = ",".join(str(i) for i in indices)
        conn = self._conn()
        conn.request("GET", f"/blobs/{key}/blocks?indices={raw}")
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
        conn.close()
        return status, data


class EvacuationTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.source = self.root / "old-disk"
        self.target = self.root / "new-disk"
        self.source.mkdir()
        self.target.mkdir()
        self.server = build_server(self.source, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )
        self.thread.start()
        self.http = HttpSession(self.port)

    def tearDown(self):
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass
        self._tmp.cleanup()

    def restart_on(self, directory: Path):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)
        self.server = build_server(directory, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )
        self.thread.start()
        self.http = HttpSession(self.port)


class BasicEvacuationTests(EvacuationTestBase):
    def test_basic_cutover_switches_live_directory_and_target_is_complete(self):
        bodies = {key_for(f"k{i}"): (f"body-{i}-".encode() * 100) for i in range(20)}
        for key, body in bodies.items():
            self.assertEqual(self.http.put(key, body), 204)

        result = self.server.evacuate(self.target)
        self.assertEqual(result, self.target.resolve())
        # The running server now serves exclusively from the new directory.
        self.assertEqual(self.server.blob_dir, self.target.resolve())
        for key, body in bodies.items():
            status, data, _ = self.http.get(key)
            self.assertEqual(status, 200)
            self.assertEqual(data, body)
            self.assertTrue((self.target / key).is_file())
            self.assertEqual((self.target / key).read_bytes(), body)
        self.assertEqual(sorted(self.http.list()), sorted(bodies))

        # The old directory can be removed without affecting the live server.
        shutil.rmtree(self.source)
        for key, body in bodies.items():
            status, data, _ = self.http.get(key)
            self.assertEqual((status, data), (200, body))

        # A fresh service started on the target alone works the same way.
        self.restart_on(self.target)
        self.assertEqual(sorted(self.http.list()), sorted(bodies))
        for key, body in bodies.items():
            status, data, _ = self.http.get(key)
            self.assertEqual((status, data), (200, body))

    def test_evacuate_same_target_twice_returns_path_without_rerun(self):
        key = key_for("once")
        self.http.put(key, b"payload")
        first = self.server.evacuate(self.target)
        self.assertEqual(first, self.target.resolve())
        # Retrying the now-complete target is idempotent.
        again = self.server.evacuate(self.target)
        self.assertEqual(again, self.target.resolve())

    def test_target_validation(self):
        with self.assertRaises(ValueError):
            self.server.evacuate(self.root / "does-not-exist")
        with self.assertRaises(ValueError):
            self.server.evacuate(self.source)  # same as live dir
        # A non-empty target on first use is rejected.
        (self.target / "squatter.blob").write_bytes(b"x")
        with self.assertRaises(ValueError):
            self.server.evacuate(self.target)
        with self.assertRaises(ValueError):
            self.server.evacuate(self.target, after_copy=1234)

    def test_only_one_evacuation_at_a_time_other_target_value_error(self):
        key_a = key_for("a")
        self.http.put(key_a, b"A" * 1000)
        started = threading.Event()
        release = threading.Event()

        def after_copy(k):
            started.set()
            release.wait(timeout=30)

        other = self.root / "other-disk"
        other.mkdir()
        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(started.wait(timeout=10))
        try:
            with self.assertRaises(ValueError):
                self.server.evacuate(other)
            # The same target concurrently joins rather than erroring.
            joined = {}
            jt = threading.Thread(
                target=lambda: joined.setdefault("r", self.server.evacuate(self.target)),
                daemon=True,
            )
            jt.start()
            jt.join(timeout=2)
            self.assertTrue(jt.is_alive())
        finally:
            release.set()
        t.join(timeout=30)
        jt.join(timeout=30)
        self.assertEqual(joined["r"], self.target.resolve())


class CallbackAndFencingTests(EvacuationTestBase):
    def test_callback_pause_never_blocks_http_reads_or_writes(self):
        key_a, key_b = key_for("alpha"), key_for("bravo")
        body_a, body_b = b"A-original" * 500, b"B-original" * 500
        self.assertEqual(self.http.put(key_a, body_a), 204)
        self.assertEqual(self.http.put(key_b, body_b), 204)

        paused = threading.Event()
        release = threading.Event()

        def after_copy(key):
            if key == key_a:
                paused.set()
                release.wait(timeout=30)

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(paused.wait(timeout=10))

        # While A's callback is paused, ordinary reads of both keys proceed,
        # served from the still-authoritative source.
        status, data, _ = self.http.get(key_a)
        self.assertEqual((status, data), (200, body_a))
        status, data, _ = self.http.get(key_b)
        self.assertEqual((status, data), (200, body_b))
        # Range reads and the batched block protocol proceed as well.
        status, data, resp = self.http.get(key_a, {"Range": "bytes=10-19"})
        self.assertEqual(status, 206)
        self.assertEqual(resp.getheader("Content-Range"),
                         f"bytes 10-19/{len(body_a)}")
        self.assertEqual(data, body_a[10:20])
        status, data = self.http.blocks(key_b, [0])
        self.assertEqual(status, 200)
        self.assertEqual(data, body_b[:B])

        # Same-content PUT stays 204; a different-content PUT on an untouched
        # key works, and writes to a fresh key work too.
        self.assertEqual(self.http.put(key_b, body_b), 204)
        key_new = key_for("charlie")
        self.assertEqual(self.http.put(key_new, b"C-new"), 204)
        # A conflicting write on the paused key itself is rejected (the key
        # is still bound to its source bytes).
        self.assertEqual(self.http.put(key_a, b"totally different"), 409)

        release.set()
        t.join(timeout=30)
        self.assertEqual(self.server.blob_dir, self.target.resolve())
        for key, body in ((key_a, body_a), (key_b, body_b), (key_new, b"C-new")):
            status, data, _ = self.http.get(key)
            self.assertEqual((status, data), (200, body))

    def test_delete_then_rewrite_while_paused_wins_over_old_copy(self):
        key_a, key_d = key_for("a"), key_for("d")
        body_a1, body_d = b"A-version-1" * 300, b"D-body" * 300
        self.http.put(key_a, body_a1)
        self.http.put(key_d, body_d)

        paused = threading.Event()
        release = threading.Event()

        def after_copy(key):
            if key == key_a:
                paused.set()
                release.wait(timeout=30)

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(paused.wait(timeout=10))

        # Delete A, then rewrite it with different content; delete D; add C.
        self.assertEqual(self.http.delete(key_a), 204)
        status, _, _ = self.http.get(key_a)
        self.assertEqual(status, 404)
        body_a2 = b"A-version-2-completely" * 300
        self.assertEqual(self.http.put(key_a, body_a2), 204)
        key_c = key_for("c")
        self.http.put(key_c, b"C-body")
        self.assertEqual(self.http.delete(key_d), 204)

        release.set()
        t.join(timeout=30)
        self.assertEqual(self.server.blob_dir, self.target.resolve())

        # Final state on the live (new) directory: A new version, B/C present,
        # D gone, nothing resurrected.
        status, data, _ = self.http.get(key_a)
        self.assertEqual((status, data), (200, body_a2))
        status, data, _ = self.http.get(key_c)
        self.assertEqual((status, data), (200, b"C-body"))
        self.assertEqual(self.http.delete(key_d), 404)
        listing = self.http.list()
        self.assertEqual(sorted(listing), sorted([key_a, key_c]))
        # The target directory on disk matches exactly (no stale blobs).
        on_disk = sorted(p.name for p in self.target.glob("*.blob"))
        self.assertEqual(on_disk, sorted([key_a, key_c]))
        self.assertEqual((self.target / key_a).read_bytes(), body_a2)
        self.assertFalse((self.target / key_d).exists())

    def test_put_same_content_204_different_409_throughout_evacuation(self):
        key = key_for("immutable")
        body = b"same-bytes" * 100
        self.http.put(key, body)
        seen = threading.Event()
        release = threading.Event()

        def after_copy(k):
            seen.set()
            release.wait(timeout=30)

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(seen.wait(timeout=10))
        self.assertEqual(self.http.put(key, body), 204)
        self.assertEqual(self.http.put(key, b"different"), 409)
        release.set()
        t.join(timeout=30)
        self.assertEqual(self.http.put(key, body), 204)
        self.assertEqual(self.http.put(key, b"different"), 409)

    def test_listing_shows_each_live_key_once(self):
        keys = [key_for(f"item-{i}") for i in range(10)]
        for i, key in enumerate(keys):
            self.http.put(key, f"body{i}".encode())
        self.server.evacuate(self.target)
        listing = self.http.list()
        self.assertEqual(sorted(listing), sorted(keys))
        self.assertEqual(len(listing), len(set(listing)))


class FailureAndResumeTests(EvacuationTestBase):
    def test_io_failure_raises_oserror_keeps_source_authoritative_and_retries(self):
        key = key_for("io")
        body = b"x" * 200_000
        self.http.put(key, body)
        calls = {"n": 0}

        def flaky_after_copy(k):
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("simulated callback I/O failure")

        with self.assertRaises(OSError):
            self.server.evacuate(self.target, after_copy=flaky_after_copy)

        # The failed attempt demotes every promoted key: reads continue from
        # the source and all confirmed HTTP operations are preserved.
        status, data, _ = self.http.get(key)
        self.assertEqual((status, data), (200, body))
        self.assertEqual(self.http.list(), [key])
        evacuation = self.server.evacuation
        self.assertIsNotNone(evacuation)
        self.assertEqual(evacuation.state, "failed")
        self.assertEqual(evacuation.promoted, set())

        # Retrying the same target resumes and succeeds.
        result = self.server.evacuate(self.target)
        self.assertEqual(result, self.target.resolve())
        status, data, _ = self.http.get(key)
        self.assertEqual((status, data), (200, body))

    def test_resume_after_simulated_interruption_uses_journal(self):
        keys = [key_for(f"r-{i}") for i in range(8)]
        for i, key in enumerate(keys):
            self.http.put(key, bytes([i]) * 1000)
        # Interrupt after the first key is fully copied by making the second
        # callback fail.
        order = []

        def fail_second(key):
            order.append(key)
            if len(order) == 2:
                raise OSError("interrupted")

        with self.assertRaises(OSError):
            self.server.evacuate(self.target, after_copy=fail_second)
        journal = self.target / _EVAC_STATE_DIR / "journal.jsonl"
        self.assertTrue(journal.is_file())
        # Resume without a callback; the already-verified replica is reused.
        result = self.server.evacuate(self.target)
        self.assertEqual(result, self.target.resolve())
        for i, key in enumerate(keys):
            self.assertEqual((self.target / key).read_bytes(), bytes([i]) * 1000)

    def test_restart_on_source_keeps_confirmed_semantics_without_rerun(self):
        # Write three keys, start an evacuation and pause it mid-flight.
        key_a, key_b, key_d = key_for("a"), key_for("b"), key_for("d")
        body_a1 = b"A-one" * 100
        self.http.put(key_a, body_a1)
        self.http.put(key_b, b"B" * 100)
        self.http.put(key_d, b"D" * 100)

        paused = threading.Event()
        release = threading.Event()
        # A real SIGKILL terminates the blocked evacuation thread with the
        # process; in-process we cancel it explicitly and join it before
        # rebuilding the server, which leaves equivalent durable state.
        cancel = threading.Event()

        def after_copy(key):
            if key == key_a:
                paused.set()
                while not release.is_set() and not cancel.is_set():
                    release.wait(timeout=0.05)
                if cancel.is_set():
                    raise OSError("simulated process kill")

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(paused.wait(timeout=10))
        # Confirm the exact crash-scenario mutations.
        self.http.delete(key_a)
        body_a2 = b"A-two-completely-different" * 50
        self.assertEqual(self.http.put(key_a, body_a2), 204)
        key_c = key_for("c")
        self.http.put(key_c, b"C")
        self.http.delete(key_d)

        # "Kill": cancel the blocked evacuation (it fails and demotes every
        # promoted replica), then rebuild a service on the OLD directory.
        cancel.set()
        t.join(timeout=10)
        self.assertFalse(t.is_alive())
        self.restart_on(self.source)

        # Immediately, with no evacuation rerun requested: A new version,
        # B and C readable, D gone.
        status, data, _ = self.http.get(key_a)
        self.assertEqual((status, data), (200, body_a2))
        status, data, _ = self.http.get(key_b)
        self.assertEqual((status, data), (200, b"B" * 100))
        status, data, _ = self.http.get(key_c)
        self.assertEqual((status, data), (200, b"C"))
        self.assertEqual(self.http.delete(key_d), 404)
        self.assertEqual(sorted(self.http.list()), sorted([key_a, key_b, key_c]))

        # Explicitly evacuate to the same target: joins an auto-resumed run
        # or resumes the journal, completing with only the post-crash content.
        result = self.server.evacuate(self.target)
        self.assertEqual(result, self.target.resolve())
        shutil.rmtree(self.source)
        status, data, _ = self.http.get(key_a)
        self.assertEqual((status, data), (200, body_a2))
        self.assertEqual(sorted(self.http.list()), sorted([key_a, key_b, key_c]))
        self.restart_on(self.target)
        status, data, _ = self.http.get(key_a)
        self.assertEqual((status, data), (200, body_a2))
        self.assertEqual(sorted(self.http.list()), sorted([key_a, key_b, key_c]))

    def test_unfinished_migration_never_requires_target_takeover(self):
        key = key_for("half")
        self.http.put(key, b"halfway")
        release = threading.Event()
        started = threading.Event()

        def after_copy(k):
            started.set()
            release.wait(timeout=30)

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        started.wait(timeout=10)
        # A brand-new service bound only to the target must not be needed;
        # the source service is fully authoritative. Restart on source alone
        # after killing the paused evacuation process.
        self.restart_on(self.source)
        status, data, _ = self.http.get(key)
        self.assertEqual((status, data), (200, b"halfway"))
        self.assertTrue((self.source / _EVAC_SOURCE_POINTER).is_file())


class CallbackResumeAndStressTests(EvacuationTestBase):
    def test_retry_callback_fires_for_keys_not_yet_promoted(self):
        keys = [key_for(f"cb-{i}") for i in range(5)]
        for i, key in enumerate(keys):
            self.http.put(key, bytes([i]) * 500)
        seen_first = []

        def fail_middle(key):
            seen_first.append(key)
            if len(seen_first) == 3:
                raise OSError("boom")

        with self.assertRaises(OSError):
            self.server.evacuate(self.target, after_copy=fail_middle)
        # The retry supplies a fresh callback; every key still gets exactly
        # one successful callback on the path to promotion.
        seen_retry = []
        result = self.server.evacuate(self.target, after_copy=seen_retry.append)
        self.assertEqual(result, self.target.resolve())
        self.assertEqual(sorted(seen_retry), sorted(keys))
        for i, key in enumerate(keys):
            status, data, _ = self.http.get(key)
            self.assertEqual((status, data), (200, bytes([i]) * 500))

    def test_concurrent_traffic_throughout_evacuation_remains_consistent(self):
        import random
        key_pool = [key_for(f"stress-{i}") for i in range(25)]
        for key in key_pool:
            self.http.put(key, b"v0:" + key.encode()[:8])
        stop = threading.Event()
        errors = []

        def worker(seed):
            rng = random.Random(seed)
            while not stop.is_set():
                key = rng.choice(key_pool)
                action = rng.randrange(4)
                try:
                    if action == 0:
                        body = b"v0:" + key.encode()[:8]
                        status = self.http.put(key, body)
                        if status not in (204, 409):
                            errors.append(f"put status {status}")
                    elif action == 1:
                        status, _ = self.http.get(key)
                        if status != 200:
                            errors.append(f"get status {status}")
                    elif action == 2:
                        status, data = self.http.get(key, {"Range": "bytes=0-3"})
                        if status != 206 or len(data) != 4:
                            errors.append(f"range status {status} len {len(data)}")
                    else:
                        self.http.list()
                except OSError as exc:
                    errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(i,), daemon=True)
                   for i in range(6)]
        for thread in threads:
            thread.start()
        try:
            self.server.evacuate(self.target)
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=15)
        self.assertEqual(errors, [])
        # Every key still serves its original bytes exactly once.
        listing = self.http.list()
        self.assertEqual(sorted(listing), sorted(key_pool))
        self.assertEqual(len(listing), len(set(listing)))
        for key in key_pool:
            status, data, _ = self.http.get(key)
            self.assertEqual((status, data), (200, b"v0:" + key.encode()[:8]))
        on_disk = sorted(p.name for p in self.target.glob("*.blob"))
        self.assertEqual(on_disk, sorted(key_pool))


class LargeMirrorNonBlockingTests(EvacuationTestBase):
    def test_large_foreground_mirror_does_not_block_other_keys(self):
        import time as _time

        # Deterministic throttle on foreground mirror copies only; source
        # uploads and all reads stay at normal speed.
        self.server.test_mirror_sleep = 1.5

        blocker = key_for("blocker")
        self.http.put(blocker, b"blocker-body")
        gate = threading.Event()
        started = threading.Event()

        def after_copy(key):
            if key == blocker:
                started.set()
                gate.wait(timeout=30)

        t = threading.Thread(
            target=lambda: self.server.evacuate(self.target, after_copy=after_copy),
            daemon=True,
        )
        t.start()
        self.assertTrue(started.wait(timeout=10))

        big_key = key_for("big")
        big_body = bytes((i * 37) & 0xFF for i in range(8 * 1024 * 1024))
        other = key_for("other")
        put_started = threading.Event()
        put_done = threading.Event()

        def big_put():
            put_started.set()
            self.assertEqual(self.http.put(big_key, big_body), 204)
            put_done.set()

        writer = threading.Thread(target=big_put, daemon=True)
        writer.start()
        self.assertTrue(put_started.wait(timeout=10))
        # While the throttled 8 MiB mirror is definitely still streaming, an
        # unrelated write and read complete quickly. If the mirror held the
        # commit lock, both would queue behind it for ~1.5 s.
        unrelated_ok = threading.Event()

        def small_op():
            self.assertEqual(self.http.put(other, b"other-bytes"), 204)
            status, data, _ = self.http.get(other)
            self.assertEqual((status, data), (200, b"other-bytes"))
            unrelated_ok.set()

        small = threading.Thread(target=small_op, daemon=True)
        begin = _time.monotonic()
        small.start()
        self.assertTrue(unrelated_ok.wait(timeout=10))
        self.assertLess(_time.monotonic() - begin, 0.8)
        # The throttled big mirror has not finished during the small operation.
        self.assertFalse(put_done.is_set())

        writer.join(timeout=30)
        self.assertTrue(put_done.is_set())
        gate.set()
        t.join(timeout=30)
        status, data, _ = self.http.get(big_key)
        self.assertEqual((status, data), (200, big_body))
        self.assertEqual((self.target / big_key).read_bytes(), big_body)


class MailboxSparseReadTests(EvacuationTestBase):
    def test_mailbox_indexed_sparse_read_identical_before_and_after_move(self):
        db = self.root / "queue.db"
        mailbox = Mailbox(db, self.source,
                          payload_url=f"http://127.0.0.1:{self.port}")
        size = 5 * B + 777
        body = bytes((i * 17 + 5) & 0xFF for i in range(size))
        message_id = mailbox.submit(body, request_id="sparseb")
        mailbox.index_payload(message_id)
        ranges = [(0, 16), (B - 4, B + 4), (2 * B + 10, 2 * B + 30),
                  (size - 9, size)]
        before = mailbox.read_ranges(message_id, ranges)
        self.assertEqual(before, tuple(body[s:e] for s, e in ranges))

        self.server.evacuate(self.target)
        # Reopen the Mailbox pointed at the same URL; the index is untouched
        # and needs no rebuild, and block reads return identical bytes.
        reopened = Mailbox(db, self.source,
                           payload_url=f"http://127.0.0.1:{self.port}")
        after = reopened.read_ranges(message_id, ranges)
        self.assertEqual(after, before)
        # A full next() verifies the whole body against the message digest.
        self.assertEqual(reopened.next(), (message_id, body))


if __name__ == "__main__":
    unittest.main()
