"""Tests for verifiable range reads (Mailbox.index_payload / read_ranges).

Covers the local and in-process HTTP transports, the durable block index,
range validation, corruption isolation and retention semantics, the 4096
indexed-message bound, and the blobservice standard single-range protocol.
The full real-subprocess + counting-proxy acceptance lives outside the
package at /workspace/verify/run_range_acceptance.py.
"""
from __future__ import annotations

import http.client
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import blobqueue
from blobqueue import (
    MAX_BODY,
    RANGE_BLOCK_SIZE as B,
    Mailbox,
    PayloadNotIndexed,
    UnreadablePayload,
    request_blob_key,
)
from blobservice.server import BlobServiceHandler, build_server


def patterned(size: int) -> bytes:
    return bytes((i * 31 + (i >> 16) + (i & 0xFF)) & 0xFF for i in range(size))


class LocalRangeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "queue.db"
        self.blobs = self.root / "blobs"
        self.mb = Mailbox(self.db, self.blobs)

    def tearDown(self):
        self._tmp.cleanup()

    def submit_message(self, size: int, request_id=None) -> tuple[int, Path]:
        body = patterned(size)
        mid = self.mb.submit(body, request_id=request_id)
        if request_id is not None:
            path = self.blobs / request_blob_key(request_id)
        else:
            path = next(self.blobs.glob("*.blob"))
        return mid, path

    def test_unindexed_read_raises_payload_not_indexed_lookup_error(self):
        mid, _path = self.submit_message(1000)
        with self.assertRaises(PayloadNotIndexed) as ctx:
            self.mb.read_ranges(mid, [(0, 10)])
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertIsInstance(ctx.exception, LookupError)

    def test_index_returns_none_and_records_block_digests(self):
        size = 5 * B + 123
        mid, _path = self.submit_message(size)
        self.assertIsNone(self.mb.index_payload(mid))
        with self.mb._connect() as db:
            row = db.execute(
                "SELECT block_size,size,block_count,length(blocks) AS blen,"
                "format FROM payload_indexes WHERE message_id=?",
                (mid,),
            ).fetchone()
        self.assertEqual(row["format"], "blobqueue-payload-index-v1")
        self.assertEqual(row["block_size"], B)
        self.assertEqual(row["size"], size)
        self.assertEqual(row["block_count"], 6)
        self.assertEqual(row["blen"], 6 * 32)

    def test_ranges_cross_boundaries_overlap_and_keep_call_order(self):
        size = 8 * B + 7
        body = patterned(size)
        mid, _path = self.submit_message(size)
        self.mb.index_payload(mid)
        ranges = [
            (B - 10, B + 10),          # crosses block 0/1
            (0, 100),                  # block 0
            (size - 50, size),         # short last block
            (2 * B, 2 * B + 7),        # block 2
            (B - 10, B + 10),          # duplicate overlap
            (B - 3, B + 3),            # nested overlap
        ]
        got = self.mb.read_ranges(mid, ranges)
        self.assertIsInstance(got, tuple)
        self.assertEqual(len(got), len(ranges))
        self.assertEqual(got, tuple(body[s:e] for s, e in ranges))

    def test_index_survives_reopen(self):
        size = 3 * B + 9
        body = patterned(size)
        mid, _path = self.submit_message(size)
        self.mb.index_payload(mid)
        reopened = Mailbox(self.db, self.blobs)
        got = reopened.read_ranges(mid, [(B + 1, B + 20)])
        self.assertEqual(got, (body[B + 1:B + 20],))

    def test_missing_message_keyerror_for_index_and_read(self):
        with self.assertRaises(KeyError) as ctx:
            self.mb.index_payload(424242)
        self.assertEqual(ctx.exception.args[0], 424242)
        with self.assertRaises(KeyError) as ctx:
            self.mb.read_ranges(424242, [(0, 1)])
        self.assertEqual(ctx.exception.args[0], 424242)

    def test_acknowledged_message_read_raises_keyerror(self):
        mid, _path = self.submit_message(100)
        self.mb.index_payload(mid)
        self.assertTrue(self.mb.acknowledge(mid))
        with self.assertRaises(KeyError) as ctx:
            self.mb.read_ranges(mid, [(0, 1)])
        self.assertEqual(ctx.exception.args[0], mid)

    def test_invalid_ranges_raise_value_error(self):
        size = 4 * B
        mid, _path = self.submit_message(size)
        self.mb.index_payload(mid)
        invalid = [
            [],
            [(0, 0)],
            [(5, 5)],
            [(-1, 2)],
            [(0, size + 1)],
            [(size, size + 1)],
            [(1, 0)],
            [(0, 1.5)],
            [("0", "1")],
            [(0, 1), (0, 1), (0, 1), (0, 1), (0, 1), (0, 1),
             (0, 1), (0, 1), (0, 1), (0, 1), (0, 1), (0, 1),
             (0, 1), (0, 1), (0, 1), (0, 1), (0, 1)],  # 17 intervals
            "not-a-range",
            None,
        ]
        for bad in invalid:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.mb.read_ranges(mid, bad)

    def test_total_return_bytes_cap_is_one_mib(self):
        size = 16 * B
        mid, _path = self.submit_message(size)
        self.mb.index_payload(mid)
        # Exactly 1 MiB across 16 intervals is allowed.
        ok = [(i * 64 * 1024, (i + 1) * 64 * 1024) for i in range(16)]
        out = self.mb.read_ranges(mid, ok)
        self.assertEqual(sum(map(len, out)), 1024 * 1024)
        # One byte over (overlapping lengths still sum) is rejected.
        with self.assertRaises(ValueError):
            self.mb.read_ranges(mid, [(0, 1024 * 1024 + 1)])
        with self.assertRaises(ValueError):
            self.mb.read_ranges(mid, [(0, 600_000), (0, 448_577)])

    def test_empty_body_indexes_but_has_no_valid_range(self):
        mid = self.mb.submit(b"")
        self.assertIsNone(self.mb.index_payload(mid))
        with self.assertRaises(ValueError):
            self.mb.read_ranges(mid, [(0, 1)])

    def test_unrequested_block_corruption_is_isolated(self):
        size = 8 * B + 7
        body = patterned(size)
        mid, path = self.submit_message(size, request_id="iso1")
        self.mb.index_payload(mid)
        ranges = [(B + 10, B + 20), (4 * B + 100, 4 * B + 200)]
        expected = tuple(body[s:e] for s, e in ranges)

        data = bytearray(path.read_bytes())
        data[6 * B + 1000] ^= 0xFF  # block 6 is never requested
        path.write_bytes(bytes(data))

        self.assertEqual(self.mb.read_ranges(mid, ranges), expected)
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.next()
        self.assertEqual(ctx.exception.message_id, mid)

        # Rebuild fails and the old index is retained and still serves.
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.index_payload(mid)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertIsNotNone(self.mb._payload_index_row(mid))
        self.assertEqual(self.mb.read_ranges(mid, ranges), expected)

    def test_requested_block_corruption_fails_whole_call_with_same_id(self):
        size = 8 * B
        body = patterned(size)
        mid, path = self.submit_message(size, request_id="reqbad")
        self.mb.index_payload(mid)
        ranges = [(B + 10, B + 20), (4 * B + 100, 4 * B + 200)]
        data = bytearray(path.read_bytes())
        data[B + 50] ^= 0xFF  # block 1 is requested
        path.write_bytes(bytes(data))
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.read_ranges(mid, ranges)
        self.assertEqual(ctx.exception.message_id, mid)

    def test_restored_body_reuses_old_index(self):
        size = 4 * B + 3
        body = patterned(size)
        mid, path = self.submit_message(size, request_id="restoreidx")
        self.mb.index_payload(mid)
        ranges = [(0, 10), (B - 5, B + 5), (size - 4, size)]
        data = bytearray(path.read_bytes())
        data[B + 2] ^= 0xFF  # block 1 is inside (B-5, B+5)
        path.write_bytes(bytes(data))
        with self.assertRaises(UnreadablePayload):
            self.mb.read_ranges(mid, ranges)
        path.write_bytes(body)
        self.assertEqual(
            self.mb.read_ranges(mid, ranges), tuple(body[s:e] for s, e in ranges)
        )

    def test_failed_first_index_leaves_message_unindexed(self):
        size = 2 * B + 11
        good = patterned(size)
        mid, path = self.submit_message(size, request_id="badfirst")
        data = bytearray(path.read_bytes())
        data[12345] ^= 0xFF
        path.write_bytes(bytes(data))
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.index_payload(mid)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertIsNone(self.mb._payload_index_row(mid))
        with self.assertRaises(PayloadNotIndexed) as ctx:
            self.mb.read_ranges(mid, [(0, 10)])
        self.assertEqual(ctx.exception.message_id, mid)

    def test_range_read_does_not_acknowledge(self):
        mid, _path = self.submit_message(500)
        self.mb.index_payload(mid)
        self.mb.read_ranges(mid, [(0, 10)])
        self.assertIsNotNone(self.mb._message_reference(mid))
        self.assertEqual(self.mb._head_id(), mid)

    def test_index_capacity_counts_only_pending_indexed_messages(self):
        old_cap = blobqueue.MAX_INDEXED_MESSAGES
        blobqueue.MAX_INDEXED_MESSAGES = 3
        self.addCleanup(setattr, blobqueue, "MAX_INDEXED_MESSAGES", old_cap)
        ids = []
        for i in range(3):
            mid, _ = self.submit_message(1 + i)
            self.assertIsNone(self.mb.index_payload(mid))
            ids.append(mid)
        overflow = self.mb.submit(b"overflow")
        with self.assertRaises(ValueError):
            self.mb.index_payload(overflow)
        # Acknowledging one frees a pending-index slot.
        self.assertTrue(self.mb.acknowledge(ids[0]))
        self.assertIsNone(self.mb.index_payload(overflow))
        # Rebuilding an existing index is never blocked by the cap.
        self.assertIsNone(self.mb.index_payload(ids[1]))


class CountingHandler(BlobServiceHandler):
    def do_GET(self):  # noqa: N802
        self.server.get_requests = getattr(self.server, "get_requests", 0) + 1
        super().do_GET()


class HttpRangeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.svc_dir = self.root / "service"
        self.svc_dir.mkdir()
        self.db = self.root / "queue.db"
        self.server = build_server(self.svc_dir, 0)
        self.server.RequestHandlerClass = CountingHandler
        self.server.get_requests = 0
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        self.mb = Mailbox(self.db, self.svc_dir, payload_url=f"http://127.0.0.1:{self.port}")

    def tearDown(self):
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass
        self._tmp.cleanup()

    def _raw_get(self, path, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", path, headers=headers or {})
        response = conn.getresponse()
        data = response.read()
        result = response.status, response.getheader("Content-Range"), \
            response.getheader("Content-Length"), data
        conn.close()
        return result

    def test_standard_single_range_protocol(self):
        key = "d" * 31 + "e.blob"
        size = 10 * B + 123
        body = patterned(size)
        (self.svc_dir / key).write_bytes(body)

        status, cr, length, data = self._raw_get(
            f"/blobs/{key}", {"Range": "bytes=100-199"}
        )
        self.assertEqual(status, 206)
        self.assertEqual(cr, f"bytes 100-199/{size}")
        self.assertEqual((length, data), ("100", body[100:200]))

        status, cr, _length, data = self._raw_get(
            f"/blobs/{key}", {"Range": f"bytes=100-{size + 1000}"}
        )
        self.assertEqual(status, 206)
        self.assertEqual(cr, f"bytes 100-{size - 1}/{size}")
        self.assertEqual(data, body[100:])

        status, cr, _l, _d = self._raw_get(
            f"/blobs/{key}", {"Range": f"bytes={size}-{size + 1}"}
        )
        self.assertEqual(status, 416)
        self.assertEqual(cr, f"bytes */{size}")

        status, cr, _l, data = self._raw_get(
            f"/blobs/{key}", {"Range": "bytes=1000-"}
        )
        self.assertEqual(status, 206)
        self.assertEqual(cr, f"bytes 1000-{size - 1}/{size}")
        self.assertEqual(data, body[1000:])

        status, _cr, length, data = self._raw_get(f"/blobs/{key}")
        self.assertEqual(status, 200)
        self.assertEqual(length, str(size))
        self.assertEqual(data, body)

    def test_remote_read_ranges_uses_one_batched_request(self):
        size = 6 * B + 50
        body = patterned(size)
        mid = self.mb.submit(body, request_id="httprange1")
        self.assertIsNone(self.mb.index_payload(mid))
        self.server.get_requests = 0  # count only the read_ranges call

        ranges = [
            (B - 5, B + 5),
            (2 * B + 10, 2 * B + 90),
            (size - 30, size),
            (B - 5, B + 5),
        ]
        got = self.mb.read_ranges(mid, ranges)
        self.assertEqual(got, tuple(body[s:e] for s, e in ranges))
        self.assertEqual(self.server.get_requests, 1)

    def test_remote_unrequested_block_corruption_is_isolated(self):
        size = 6 * B
        body = patterned(size)
        request_id = "httpiso"
        mid = self.mb.submit(body, request_id=request_id)
        self.mb.index_payload(mid)
        key_path = self.svc_dir / request_blob_key(request_id)
        ranges = [(B + 1, B + 10), (3 * B + 1, 3 * B + 10)]
        expected = tuple(body[s:e] for s, e in ranges)

        data = bytearray(key_path.read_bytes())
        data[5 * B + 9] ^= 0xFF  # block 5 untouched by ranges
        key_path.write_bytes(bytes(data))
        self.assertEqual(self.mb.read_ranges(mid, ranges), expected)

        data = bytearray(key_path.read_bytes())
        data[B + 2] ^= 0xFF  # now corrupt a requested block
        key_path.write_bytes(bytes(data))
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.read_ranges(mid, ranges)
        self.assertEqual(ctx.exception.message_id, mid)

    def test_remote_service_offline_raises_unreadable(self):
        size = B + 7
        body = patterned(size)
        mid = self.mb.submit(body, request_id="httpoffline")
        self.mb.index_payload(mid)
        self.server.shutdown()
        self.server.server_close()
        with self.assertRaises(UnreadablePayload) as ctx:
            self.mb.read_ranges(mid, [(0, 10)])
        self.assertEqual(ctx.exception.message_id, mid)

        # A fresh service on a new port over the same directory serves the
        # durable index again.
        self.server = build_server(self.svc_dir, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        self.mb.payload_url = f"http://127.0.0.1:{self.port}"
        self.assertEqual(
            self.mb.read_ranges(mid, [(0, 10)]), (body[0:10],)
        )

    def test_16mib_message_full_contract_in_process(self):
        # Exercise the exact per-block scheme at the documented ceiling.
        body = bytes(range(256)) * (MAX_BODY // 256)
        mid = self.mb.submit(body, request_id="httpbig16")
        self.assertIsNone(self.mb.index_payload(mid))
        ranges = [
            (0, 1),
            (B - 1, B + 1),
            (128 * B - 7, 128 * B + 7),
            (255 * B + 100, MAX_BODY),
        ]
        self.server.get_requests = 0
        got = self.mb.read_ranges(mid, ranges)
        self.assertEqual(got, tuple(body[s:e] for s, e in ranges))
        self.assertEqual(self.server.get_requests, 1)


if __name__ == "__main__":
    unittest.main()
