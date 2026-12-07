"""Tests for online quarantine and mirror-based payload repair.

Covers Mailbox.quarantine / repair_payload, DeliveryPool claim revocation,
durable cross-instance state, block-level mirror assembly, the
before_install hook and local/HTTP install failure/retry semantics.
"""
from __future__ import annotations

import hashlib
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import (
    DeliveryPool,
    Mailbox,
    PayloadNotIndexed,
    UnreadablePayload,
    request_blob_key,
)
from blobservice.server import BlobServiceHandler, build_server


def patterned(size: int) -> bytes:
    return bytes((i * 31 + (i >> 16) + (i & 0xFF)) & 0xFF for i in range(size))


BLOCK = 64 * 1024


class FakeClock:
    def __init__(self, value: int = 1000):
        self.value = value

    def __call__(self) -> int:
        return self.value


class QuarantineTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "queue.db"
        self.blobs = self.root / "blobs"
        self.outdir = self.root / "deliveries"
        self.mailbox = Mailbox(self.db, self.blobs)

    def tearDown(self):
        self._tmp.cleanup()

    def blobs_for(self, mid: int) -> Path:
        with self.mailbox._connect() as db:
            row = db.execute("SELECT file FROM messages WHERE id=?", (mid,)).fetchone()
        return self.blobs / row["file"]


class QuarantineStateTests(QuarantineTestBase):
    def test_missing_message_is_false_existing_and_repeat_are_true(self):
        self.assertFalse(self.mailbox.quarantine(999))
        mid = self.mailbox.submit(b"body")
        self.assertTrue(self.mailbox.quarantine(mid))
        self.assertTrue(self.mailbox.quarantine(mid))
        reopened = Mailbox(self.db, self.blobs)
        self.assertTrue(reopened.quarantine(mid))

    def test_next_skips_quarantined_in_original_order(self):
        a = self.mailbox.submit(b"A" * 100)
        b = self.mailbox.submit(b"B" * 100)
        c = self.mailbox.submit(b"C" * 100)
        self.assertTrue(self.mailbox.quarantine(a))
        self.assertEqual(self.mailbox.next(), (b, b"B" * 100))
        self.assertTrue(self.mailbox.quarantine(c))
        self.assertEqual(self.mailbox.next(), (b, b"B" * 100))
        self.assertTrue(self.mailbox.acknowledge(b))
        self.assertIsNone(self.mailbox.next())

    def test_survives_other_process_instance(self):
        mid = self.mailbox.submit(b"shared")
        other = Mailbox(self.db, self.blobs)
        self.assertTrue(other.quarantine(mid))
        self.assertIsNone(self.mailbox.next())

    def test_read_ranges_and_acknowledge_still_work(self):
        size = 3 * BLOCK + 7
        body = patterned(size)
        mid = self.mailbox.submit(body, request_id="qr")
        self.mailbox.index_payload(mid)
        self.assertTrue(self.mailbox.quarantine(mid))
        self.assertEqual(
            self.mailbox.read_ranges(mid, [(0, 10), (size - 5, size)]),
            (body[:10], body[size - 5:]),
        )
        self.assertIsNone(self.mailbox.next())
        self.assertTrue(self.mailbox.acknowledge(mid))

    def test_checkpoint_still_archives_quarantined_message(self):
        from blobqueue import checkpoint, restore

        mid = self.mailbox.submit(b"archived", request_id="arch")
        self.assertTrue(self.mailbox.quarantine(mid))
        archive = checkpoint(self.mailbox, self.root / "dr")
        restored = restore(archive, self.root / "restored")
        # Quarantine is current-library state; the restored library sees the
        # message normally.
        self.assertEqual(restored.next(), (mid, b"archived"))


class ClaimRevocationTests(QuarantineTestBase):
    def setUp(self):
        super().setUp()
        self.clock = FakeClock()
        self.pool = DeliveryPool(self.mailbox, self.outdir, 1 << 20, clock=self.clock)

    def test_reserve_skips_quarantined(self):
        a = self.mailbox.submit(b"A" * 10)
        b = self.mailbox.submit(b"B" * 10)
        self.mailbox.quarantine(a)
        claim = self.pool.reserve("w1", 60)
        self.assertEqual(claim[0], b)

    def test_active_claim_is_revoked_and_late_deliver_is_none(self):
        body = b"revoked-body" * 200
        mid = self.mailbox.submit(body, request_id="revoke")
        _id, token, _size = self.pool.reserve("w1", 60)
        self.assertTrue(self.mailbox.quarantine(mid))
        calls = []
        self.assertIsNone(self.pool.deliver(mid, token, after_publish=calls.append))
        self.assertFalse((self.outdir / f"{mid}.msg").exists())
        self.assertEqual(calls, [])
        # Quota was released: the revoked claim no longer occupies bytes.
        other = self.mailbox.submit(b"other" * 10)
        small = DeliveryPool(self.mailbox, self.outdir, len(body), clock=self.clock)
        claim = small.reserve("w2", 60)
        self.assertIsNotNone(claim)
        self.assertEqual(claim[0], other)

    def test_quarantine_survives_pool_reopen_and_old_token(self):
        mid = self.mailbox.submit(b"persist")
        _id, token, _size = self.pool.reserve("w1", 60)
        self.mailbox.quarantine(mid)
        reopened_mb = Mailbox(self.db, self.blobs)
        reopened = DeliveryPool(reopened_mb, self.outdir, 1 << 20, clock=self.clock)
        self.assertIsNone(reopened.deliver(mid, token))
        self.assertFalse((self.outdir / f"{mid}.msg").exists())

    def test_visible_published_claim_returns_false_and_still_confirms(self):
        body = b"pending-confirmation" * 100
        mid = self.mailbox.submit(body, request_id="visible")
        _id, token, _size = self.pool.reserve("w1", 60)

        def raise_after_publish(path):
            raise RuntimeError("stop before confirmation")

        with self.assertRaises(RuntimeError):
            self.pool.deliver(mid, token, after_publish=raise_after_publish)
        final = self.outdir / f"{mid}.msg"
        self.assertTrue(final.is_file())
        self.assertFalse(self.mailbox.quarantine(mid))
        # The original token still completes the pending confirmation.
        self.assertEqual(self.pool.deliver(mid, token), final)
        self.assertIsNone(self.mailbox._head_id())


class RepairLocalTests(QuarantineTestBase):
    def make(self, size, request_id="repair"):
        body = patterned(size)
        mid = self.mailbox.submit(body, request_id=request_id)
        self.mailbox.index_payload(mid)
        path = self.blobs_for(mid)
        path.write_bytes(bytes(size))
        # A mirror that is byte-identical to the good body is the simplest
        # source of trusted blocks.
        mirror = self.root / f"mirror-{request_id}.bin"
        mirror.write_bytes(body)
        return mid, body, path, mirror

    def test_invalid_arguments_and_state(self):
        mid = self.mailbox.submit(b"x" * 10, request_id="args")
        mirror = self.root / "m"
        mirror.write_bytes(b"x" * 10)
        for bad in ("not-a-path", [], [mirror] * 5, [None]):
            with self.assertRaises(ValueError):
                self.mailbox.repair_payload(mid, bad)
        # Not quarantined yet.
        with self.assertRaises(ValueError):
            self.mailbox.repair_payload(mid, [mirror])
        self.assertTrue(self.mailbox.quarantine(mid))
        with self.assertRaises(KeyError) as ctx:
            self.mailbox.repair_payload(12345, [mirror])
        self.assertEqual(ctx.exception.args[0], 12345)
        # Acknowledged (from quarantine) also raises KeyError.
        self.assertTrue(self.mailbox.acknowledge(mid))
        with self.assertRaises(KeyError) as ctx:
            self.mailbox.repair_payload(mid, [mirror])
        self.assertEqual(ctx.exception.args[0], mid)

    def test_missing_index_keeps_quarantine(self):
        mid = self.mailbox.submit(b"unindexed", request_id="unindexed")
        mirror = self.root / "m"
        mirror.write_bytes(b"unindexed")
        self.assertTrue(self.mailbox.quarantine(mid))
        with self.assertRaises(PayloadNotIndexed) as ctx:
            self.mailbox.repair_payload(mid, [mirror])
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertIsNone(self.mailbox.next())

    def test_unreadable_mirrors_keep_quarantine_and_report_id(self):
        size = 4 * BLOCK + 321
        mid, _body, _path, _mirror = self.make(size)
        self.assertTrue(self.mailbox.quarantine(mid))
        broken = self.root / "broken"
        broken.write_bytes(bytes(size))
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mailbox.repair_payload(mid, [broken, self.root / "absent"])
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertIsNone(self.mailbox.next())

    def test_complementary_corrupt_mirrors_repair(self):
        size = 8 * BLOCK + 13
        body = patterned(size)
        mid = self.mailbox.submit(body, request_id="complement")
        self.mailbox.index_payload(mid)
        path = self.blobs_for(mid)
        path.write_bytes(bytes(size))
        left = bytearray(body)
        right = bytearray(body)
        for index in range(((size - 1) // BLOCK) + 1):
            if index % 2 == 0:
                left[index * BLOCK:index * BLOCK + 7] = bytes(7)
            else:
                right[index * BLOCK:index * BLOCK + 7] = bytes(7)
        left_path = self.root / "left"
        right_path = self.root / "right"
        left_path.write_bytes(bytes(left))
        right_path.write_bytes(bytes(right))
        self.assertTrue(self.mailbox.quarantine(mid))

        # Only left leaves odd blocks bad; only right leaves even bad.
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mailbox.repair_payload(mid, [left_path])
        self.assertEqual(ctx.exception.message_id, mid)
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mailbox.repair_payload(mid, [right_path])
        self.assertEqual(ctx.exception.message_id, mid)

        self.assertTrue(self.mailbox.repair_payload(mid, [left_path, right_path]))
        self.assertEqual(self.mailbox.next(), (mid, body))
        # The original index still serves the installed body.
        expected = (body[BLOCK - 5:BLOCK + 5], body[size - 7:])
        self.assertEqual(
            self.mailbox.read_ranges(mid, [(BLOCK - 5, BLOCK + 5), (size - 7, size)]),
            expected,
        )
        # The same request key returns the original id.
        self.assertEqual(self.mailbox.submit(body, request_id="complement"), mid)

    def test_truncated_and_overlong_mirrors(self):
        body = patterned(2 * BLOCK + 5)
        mid = self.mailbox.submit(body, request_id="trunc")
        self.mailbox.index_payload(mid)
        short = self.root / "short"
        short.write_bytes(body[: BLOCK + 3])  # kills blocks 1 and 2
        long = self.root / "long"
        long.write_bytes(body + b"junk" * 100)
        self.assertTrue(self.mailbox.quarantine(mid))
        with self.assertRaises(UnreadablePayload):
            self.mailbox.repair_payload(mid, [short])
        self.assertTrue(self.mailbox.repair_payload(mid, [long]))
        self.assertEqual(self.mailbox.next(), (mid, body))

    def test_before_install_acknowledge_is_not_resurrected(self):
        body = b"ack-during-callback" * 50
        mid = self.mailbox.submit(body, request_id="ackcb")
        self.mailbox.index_payload(mid)
        self.blobs_for(mid).write_bytes(bytes(len(body)))
        mirror = self.root / "mirror"
        mirror.write_bytes(body)
        self.assertTrue(self.mailbox.quarantine(mid))
        outcome = {}

        def ack_it():
            outcome["acked"] = self.mailbox.acknowledge(mid)
            outcome["next"] = self.mailbox.next()

        self.assertFalse(self.mailbox.repair_payload(mid, [mirror], ack_it))
        self.assertTrue(outcome["acked"])
        self.assertIsNone(outcome["next"])
        self.assertIsNone(self.mailbox._message_reference(mid))
        # A repeated request key still returns the original id.
        self.assertEqual(self.mailbox.submit(body, request_id="ackcb"), mid)
        self.assertIsNone(self.mailbox.next())

    def test_repair_then_ack_is_collectable(self):
        body = patterned(2 * BLOCK + 1)
        mid = self.mailbox.submit(body, request_id="collectafter")
        self.mailbox.index_payload(mid)
        self.blobs_for(mid).write_bytes(bytes(len(body)))
        mirror = self.root / "m"
        mirror.write_bytes(body)
        self.assertTrue(self.mailbox.quarantine(mid))
        self.assertTrue(self.mailbox.repair_payload(mid, [mirror]))
        self.assertTrue(self.mailbox.acknowledge(mid))
        removed = self.mailbox.collect()
        self.assertIn(request_blob_key("collectafter"), removed)

    def test_local_install_failure_keeps_quarantine_and_retries(self):
        body = patterned(BLOCK + 9)
        mid = self.mailbox.submit(body, request_id="iofail")
        self.mailbox.index_payload(mid)
        path = self.blobs_for(mid)
        path.write_bytes(bytes(len(body)))
        mirror = self.root / "m"
        mirror.write_bytes(body)
        self.assertTrue(self.mailbox.quarantine(mid))

        target_blob_name = path.name
        original_store = self.mailbox._install_local_payload

        def broken_install(blob_key, data):
            raise OSError("disk full")

        self.mailbox._install_local_payload = broken_install
        try:
            with self.assertRaises(OSError):
                self.mailbox.repair_payload(mid, [mirror])
        finally:
            self.mailbox._install_local_payload = original_store
        self.assertIsNone(self.mailbox.next())
        self.assertNotEqual(path.read_bytes(), body)

        self.assertTrue(self.mailbox.repair_payload(mid, [mirror]))
        self.assertEqual(self.mailbox.next(), (mid, body))
        self.assertEqual(path.name, target_blob_name)


class RepairRemoteTests(QuarantineTestBase):
    def start_service(self):
        self.svc_dir = self.root / "service-blobs"
        self.server = build_server(self.svc_dir, 0)
        port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self.thread.start()
        self.addCleanup(self._stop_server)
        url = f"http://127.0.0.1:{port}"
        self.mailbox.payload_url = url
        return url

    def _stop_server(self):
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass

    def test_remote_repair_offline_failure_then_restart(self):
        self.start_service()
        body = patterned(3 * BLOCK + 11)
        mid = self.mailbox.submit(body, request_id="remote")
        self.mailbox.index_payload(mid)
        key = request_blob_key("remote")
        # Corrupt the service copy directly (index still describes the body).
        (self.svc_dir / key).write_bytes(bytes(len(body)))
        mirror = self.root / "mirror"
        mirror.write_bytes(body)
        self.assertTrue(self.mailbox.quarantine(mid))

        self._stop_server()
        with self.assertRaises(OSError):
            self.mailbox.repair_payload(mid, [mirror])
        self.assertIsNone(self.mailbox.next())

        # Restart the service on the same directory and retry.
        self.server = build_server(self.svc_dir, 0)
        port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self.thread.start()
        self.addCleanup(self._stop_server)
        self.mailbox.payload_url = f"http://127.0.0.1:{port}"
        self.assertTrue(self.mailbox.repair_payload(mid, [mirror]))
        self.assertEqual((self.svc_dir / key).read_bytes(), body)
        self.assertEqual(self.mailbox.next(), (mid, body))
        self.assertEqual(
            self.mailbox.read_ranges(mid, [(0, 5), (len(body) - 3, len(body))]),
            (body[:5], body[-3:]),
        )
        self.assertEqual(self.mailbox.submit(body, request_id="remote"), mid)

    def test_remote_install_removes_corrupt_service_copy(self):
        self.start_service()
        body = patterned(2 * BLOCK + 3)
        mid = self.mailbox.submit(body, request_id="remote2")
        self.mailbox.index_payload(mid)
        key = request_blob_key("remote2")
        (self.svc_dir / key).write_bytes(bytes(len(body)))
        mirror = self.root / "mirror"
        mirror.write_bytes(body)
        self.assertTrue(self.mailbox.quarantine(mid))
        self.assertTrue(self.mailbox.repair_payload(mid, [mirror]))
        self.assertEqual((self.svc_dir / key).read_bytes(), body)
        self.assertEqual(self.mailbox.next(), (mid, body))


if __name__ == "__main__":
    unittest.main()
