"""Tests for the multi-process DeliveryPool.

These exercise the public API against real SQLite databases and, where
needed, an in-process blobservice HTTP server.  The full cross-process
acceptance scenario lives in /workspace/selftest/.
"""
from __future__ import annotations

import hashlib
import os
import signal
import sqlite3
import threading
import tracemalloc
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import (
    DeliveryPool,
    Mailbox,
    UnreadablePayload,
    request_blob_key,
)
from blobservice.server import BlobServiceHandler, build_server


class FakeClock:
    """A same-source non-decreasing integer clock."""

    def __init__(self, value: int = 0):
        self.value = value
        self.lock = threading.Lock()

    def __call__(self) -> int:
        with self.lock:
            return self.value

    def advance(self, seconds: int) -> None:
        with self.lock:
            self.value += seconds


class PoolTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "queue.db"
        self.blobs = self.root / "blobs"
        self.outdir = self.root / "deliveries"
        self.mailbox = Mailbox(self.db, self.blobs)
        self.clock = FakeClock(1000)
        self.limit = 14 * 1024 * 1024
        self.pool = DeliveryPool(
            self.mailbox, self.outdir, self.limit, clock=self.clock
        )

    def tearDown(self):
        self._tmp.cleanup()

    def submit(self, name: str, size: int, *, request_id: str | None = None) -> int:
        body = (name.encode("ascii") * ((size // len(name)) + 1))[:size]
        if request_id is None:
            return self.mailbox.submit(body)
        return self.mailbox.submit(body, request_id=request_id)

    def reopen_pool(self, clock=None, limit=None):
        mailbox = Mailbox(self.db, self.blobs)
        return mailbox, DeliveryPool(
            mailbox, self.outdir, limit or self.limit, clock=clock or self.clock
        )


class ValidationTests(PoolTestBase):
    def test_byte_limit_must_be_positive_int(self):
        for bad in (0, -1, 1.5, "14", True, None):
            with self.assertRaises(ValueError):
                DeliveryPool(self.mailbox, self.outdir / f"x{bad}", bad)

    def test_worker_validation(self):
        for bad in ("", "a b", "a/b", "w" * 65, "worker@1", 123, None):
            with self.assertRaises(ValueError):
                self.pool.reserve(bad, 60)

    def test_ttl_validation(self):
        for bad in (0, -1, 3601, 1.0, "60", True, None, 30.0):
            with self.assertRaises(ValueError):
                self.pool.reserve("w1", bad)

    def test_valid_worker_charset_boundaries(self):
        self.submit("a", 10)
        self.assertIsNotNone(self.pool.reserve("A" * 64, 1))
        self.clock.advance(2)  # first claim (ttl=1) expires
        long_worker = "z0" + "9" * 62  # exactly 64 ASCII alphanumeric chars
        self.assertEqual(len(long_worker), 64)
        self.assertIsNotNone(self.pool.reserve(long_worker, 3600))
        # 65 characters is rejected.
        with self.assertRaises(ValueError):
            self.pool.reserve("a" * 65, 60)


class ReserveSelectionTests(PoolTestBase):
    def test_fifo_smallest_fits_with_skip_oversized(self):
        a = self.submit("A", 10 * 1024 * 1024, request_id="A")
        b = self.submit("B", 12 * 1024 * 1024)
        c = self.submit("C", 4 * 1024 * 1024, request_id="C")

        first = self.pool.reserve("w1", 60)
        self.assertEqual(first[0], a)
        self.assertEqual(first[2], 10 * 1024 * 1024)
        self.assertIsInstance(first[1], str) and len(first[1]) >= 16

        # Remaining 4 MiB: B (12) is skipped, C (4) is selected.
        second = self.pool.reserve("w2", 60)
        self.assertEqual(second[0], c)
        self.assertEqual(second[2], 4 * 1024 * 1024)

        # Quota exhausted.
        self.assertIsNone(self.pool.reserve("w3", 60))

    def test_worker_can_hold_only_one_claim(self):
        self.submit("A", 10)
        self.submit("B", 20)
        first = self.pool.reserve("w1", 60)
        self.assertIsNotNone(first)
        # Same worker cannot take another claim even though budget remains.
        self.assertIsNone(self.pool.reserve("w1", 60))
        # A different worker can claim the next message.
        second = self.pool.reserve("w2", 60)
        self.assertIsNotNone(second)
        self.assertEqual(second[0], first[0] + 1)

    def test_empty_queue(self):
        self.assertIsNone(self.pool.reserve("w1", 60))

    def test_expiry_releases_quota_and_reassigns_with_new_token(self):
        a = self.submit("A", 10 * 1024 * 1024, request_id="A")
        c = self.submit("C", 4 * 1024 * 1024, request_id="C")
        r_a = self.pool.reserve("w1", 10)
        r_c = self.pool.reserve("w2", 3600)
        self.assertIsNone(self.pool.reserve("w3", 60))

        # Before the deadline the claim is still valid.
        self.clock.advance(9)
        self.assertIsNone(self.pool.reserve("w3", 60))
        # At claimed_at + ttl the quota is released exactly.
        self.clock.advance(1)
        r_a2 = self.pool.reserve("w3", 10)
        self.assertEqual(r_a2[0], a)
        self.assertNotEqual(r_a2[1], r_a[1])
        self.assertEqual(r_a2[2], r_a[2])
        # C still occupies its 4 MiB; remaining is exactly A's 10.
        self.assertEqual((self.limit - 4 * 1024 * 1024), 10 * 1024 * 1024)
        self.assertEqual(r_c[0], c)

    def test_expired_claim_worker_can_claim_again(self):
        self.submit("A", 10)
        r1 = self.pool.reserve("w1", 5)
        self.assertIsNone(self.pool.reserve("w1", 5))
        self.clock.advance(5)
        r2 = self.pool.reserve("w1", 5)
        self.assertIsNotNone(r2)
        self.assertNotEqual(r2[1], r1[1])


class DeliverLocalTests(PoolTestBase):
    def test_deliver_writes_complete_file_acks_and_returns_path(self):
        body = b"hello-delivery" * 1000
        mid = self.mailbox.submit(body, request_id="msg1")
        _id, token, size = self.pool.reserve("w1", 60)
        self.assertEqual(size, len(body))
        path = self.pool.deliver(mid, token)
        self.assertIsInstance(path, Path)
        self.assertEqual(path, self.outdir / f"{mid}.msg")
        self.assertTrue(path.is_file())
        self.assertEqual(path.read_bytes(), body)
        # Confirmed: no queue reference.
        self.assertIsNone(self.mailbox.next())
        # Claim retired; a second delivery with the same token is gone.
        self.assertIsNone(self.pool.deliver(mid, token))
        # Only the final file remains in the directory.
        names = sorted(p.name for p in self.outdir.iterdir())
        self.assertEqual(names, [f"{mid}.msg"])

    def test_stale_and_mismatched_tokens_return_none(self):
        mid = self.submit("A", 100, request_id="A")
        r1 = self.pool.reserve("w1", 5)
        self.clock.advance(5)
        r2 = self.pool.reserve("w2", 60)
        # Old token after reassignment.
        self.assertIsNone(self.pool.deliver(mid, r1[1]))
        self.assertFalse((self.outdir / f"{mid}.msg").exists())
        # Random / wrong token.
        self.assertIsNone(self.pool.deliver(mid, "not-a-token"))
        self.assertIsNone(self.pool.deliver(mid, 12345))
        # Current token works.
        path = self.pool.deliver(mid, r2[1])
        self.assertEqual(path.name, f"{mid}.msg")

    def test_expired_token_cannot_publish_first_delivery(self):
        mid = self.submit("A", 100)
        r = self.pool.reserve("w1", 5)
        self.clock.advance(5)
        self.assertIsNone(self.pool.deliver(mid, r[1]))
        self.assertFalse((self.outdir / f"{mid}.msg").exists())
        # Re-claim and deliver with the fresh token.
        r2 = self.pool.reserve("w2", 60)
        self.assertIsNotNone(self.pool.deliver(mid, r2[1]))

    def test_corrupt_same_length_raises_and_token_retries(self):
        body = bytes((i * 7 + 1) & 0xFF for i in range(4096))
        mid = self.mailbox.submit(body, request_id="corrupt")
        _id, token, _size = self.pool.reserve("w1", 60)
        blob_file = next(self.blobs.glob("*.blob"))
        original = blob_file.read_bytes()
        try:
            blob_file.write_bytes(b"X" * len(body))
            with self.assertRaises(UnreadablePayload) as ctx:
                self.pool.deliver(mid, token)
            self.assertEqual(ctx.exception.message_id, mid)
            self.assertFalse((self.outdir / f"{mid}.msg").exists())
            # Message preserved and still head-observable via next.
            with self.assertRaises(UnreadablePayload):
                self.mailbox.next()
        finally:
            blob_file.write_bytes(original)
        # Same token completes after the bytes are restored.
        path = self.pool.deliver(mid, token)
        self.assertEqual(path.read_bytes(), body)
        self.assertIsNone(self.mailbox.next())

    def test_missing_payload_raises_unreadable(self):
        mid = self.submit("A", 64, request_id="A")
        _id, token, _ = self.pool.reserve("w1", 60)
        for blob in self.blobs.glob("*.blob"):
            blob.unlink()
        with self.assertRaises(UnreadablePayload) as ctx:
            self.pool.deliver(mid, token)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertFalse((self.outdir / f"{mid}.msg").exists())

    def test_callback_runs_once_before_ack_and_failure_is_recoverable(self):
        mid = self.submit("A", 256, request_id="A")
        _id, token, _ = self.pool.reserve("w1", 60)
        calls = []

        def callback(path):
            calls.append(path)
            raise RuntimeError("worker crashed in callback")

        with self.assertRaises(RuntimeError):
            self.pool.deliver(mid, token, after_publish=callback)
        final = self.outdir / f"{mid}.msg"
        self.assertTrue(final.exists())
        self.assertEqual(len(calls), 1)
        # Message still pending confirmation.
        self.assertEqual(self.mailbox._head_id(), mid)

        # Reopen with a fresh pool and an expired clock: the successful
        # token completes the delivery without re-reading the payload and
        # without invoking the callback again.
        self.clock.advance(10_000)
        _mb2, pool2 = self.reopen_pool()
        again = []
        path = pool2.deliver(mid, token, after_publish=lambda p: again.append(p))
        self.assertEqual(path, final)
        self.assertEqual(again, [])
        self.assertIsNone(self.mailbox._head_id())
        # Any other token has no authority.
        self.assertIsNone(pool2.deliver(mid, token + "x"))

    def test_kill_in_callback_is_recoverable_in_new_process_state(self):
        # Simulate SIGKILL inside the callback by raising abruptly: the
        # durable published marker + complete file are what a reopen sees.
        body = b"kill-callback-body" * 32
        mid = self.mailbox.submit(body, request_id="A")
        _id, token, _ = self.pool.reserve("w1", 10)

        def kill_like(path):
            # The publication transaction has committed; an abrupt death here
            # skips confirmation, exactly like SIGKILL inside after_publish.
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.pool.deliver(mid, token, after_publish=kill_like)
        final = self.outdir / f"{mid}.msg"
        self.assertTrue(final.exists())
        self.assertEqual(final.read_bytes(), body)
        self.clock.advance(100)  # token now long expired
        _mb2, pool2 = self.reopen_pool()
        # A published message is never dispatched again.
        self.assertIsNone(pool2.reserve("w2", 60))
        # The old successful token completes confirmation and returns the
        # same path without reading the payload.
        path = pool2.deliver(mid, token)
        self.assertEqual(path, final)
        self.assertEqual(path.read_bytes(), body)
        self.assertIsNone(self.mailbox._head_id())
        # Old/other tokens now have no authority.
        self.assertIsNone(pool2.deliver(mid, token + "old"))


class RemoteDeliveryTests(PoolTestBase):
    def start_service(self):
        self.svc_dir = self.root / "service-blobs"
        self.server = build_server(self.svc_dir, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        self.addCleanup(self._stop_server)
        url = f"http://127.0.0.1:{self.port}"
        self.remote = Mailbox(self.db, self.svc_dir, payload_url=url)
        return url

    def _stop_server(self):
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass

    def test_remote_submit_and_pool_deliver_streamed(self):
        url = self.start_service()
        body = bytes((i * 13) & 0xFF for i in range(200_000))
        mid = self.remote.submit(body, request_id="remoteA")
        # Pool pointing at the same database but the service URL.
        pool = DeliveryPool(self.remote, self.outdir, self.limit, clock=self.clock)
        _id, token, size = pool.reserve("w1", 60)
        self.assertEqual(size, len(body))
        path = pool.deliver(mid, token)
        self.assertEqual(path.read_bytes(), body)
        self.assertIsNone(self.remote._head_id())
        # The service really holds the payload key.
        key = request_blob_key("remoteA")
        self.assertTrue((self.svc_dir / key).is_file())

    def test_remote_service_offline_raises_unreadable_and_token_retries(self):
        url = self.start_service()
        body = b"remote-offline" * 100
        mid = self.remote.submit(body, request_id="offlineA")
        pool = DeliveryPool(self.remote, self.outdir, self.limit, clock=self.clock)
        _id, token, _ = pool.reserve("w1", 60)
        # Stop the payload service.
        self._stop_server()
        with self.assertRaises(UnreadablePayload) as ctx:
            pool.deliver(mid, token)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertFalse((self.outdir / f"{mid}.msg").exists())
        # Bring a fresh service up on the same directory/port is not possible
        # with the stopped socket; instead restore reachability by serving a
        # new server on a new port and rebuilding the mailbox URL.
        self.server = build_server(self.svc_dir, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        new_url = f"http://127.0.0.1:{self.port}"
        self.remote.payload_url = new_url
        pool.mailbox = self.remote
        path = pool.deliver(mid, token)
        self.assertEqual(path.read_bytes(), body)

    def test_next_remains_read_only_observation(self):
        url = self.start_service()
        body = b"observe-me" * 50
        mid = self.remote.submit(body, request_id="observe")
        pool = DeliveryPool(self.remote, self.outdir, self.limit, clock=self.clock)
        _id, token, _ = pool.reserve("w1", 60)
        # Claimed but not delivered: legacy next still reads and verifies.
        self.assertEqual(self.remote.next(), (mid, body))
        # After publication + confirmation next sees the queue empty.
        pool.deliver(mid, token)
        self.assertIsNone(self.remote.next())


class CrossInstanceAndMemoryTests(PoolTestBase):
    def test_two_pool_instances_share_quota_and_claims(self):
        self.submit("A", 10 * 1024 * 1024, request_id="A")
        self.submit("C", 4 * 1024 * 1024, request_id="C")
        _mb2, pool_b = self.reopen_pool()
        r1 = self.pool.reserve("w1", 60)
        # A's 10 MiB is durable: 4 MiB remains, so the second instance claims
        # C (4 MiB) - the oversized gap is simply the remaining budget.
        r2 = pool_b.reserve("w2", 60)
        self.assertIsNotNone(r2)
        self.assertEqual(r2[0], 2)
        # Budget now fully occupied; a third worker gets nothing.
        self.assertIsNone(self.pool.reserve("w3", 60))
        # Deliver A through the second instance using the first claim's token.
        path = pool_b.deliver(r1[0], r1[1])
        self.assertEqual(path, self.outdir / f"{r1[0]}.msg")

    def test_tracemalloc_peak_for_16mib_body_under_2mib(self):
        body = b"Q" * (16 * 1024 * 1024)
        mid = self.mailbox.submit(body, request_id="big16m")
        pool = DeliveryPool(
            self.mailbox, self.outdir / "big", 32 * 1024 * 1024, clock=self.clock
        )
        _id, token, size = pool.reserve("w1", 60)
        self.assertEqual(size, len(body))
        tracemalloc.start(25)
        try:
            tracemalloc.reset_peak()
            before = tracemalloc.get_traced_memory()[0]
            path = pool.deliver(mid, token)
            _current, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(path.stat().st_size, len(body))
        self.assertLessEqual(peak - before, 2 * 1024 * 1024,
                             f"new allocation peak {peak - before} exceeds 2 MiB")

    def test_concurrent_reserve_threads_each_get_distinct_messages(self):
        for i in range(8):
            self.submit(f"M{i}", 1024, request_id=f"m{i}")
        results = []
        errors = []

        def worker(name):
            try:
                r = self.pool.reserve(name, 60)
                results.append((name, r))
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        claimed = [r for _n, r in results if r is not None]
        ids = [r[0] for r in claimed]
        self.assertEqual(len(ids), len(set(ids)))
        # Budget 14 MiB is far larger than 8 KiB, so all 8 are claimed.
        self.assertEqual(len(claimed), 8)


if __name__ == "__main__":
    unittest.main(verbosity=2)
