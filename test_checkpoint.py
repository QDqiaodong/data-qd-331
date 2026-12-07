"""Unit tests for online checkpoint archives and restore.

The full cross-process acceptance scenario (real blobservice subprocess,
SIGKILL inside after_cut, source library removal, receipt repair and retry)
lives in /workspace/selftest/.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import (
    ARCHIVE_BLOB_DIR,
    ARCHIVE_MANIFEST,
    InvalidReceipt,
    Mailbox,
    UnreadablePayload,
    checkpoint,
    request_blob_key,
    restore,
)
from blobservice.server import build_server


def body_for(name: str, size: int) -> bytes:
    return (name.encode("ascii") * ((size // len(name)) + 1))[:size]


class CheckpointTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "queue.db"
        self.blobs = self.root / "blobs"
        self.mailbox = Mailbox(self.db, self.blobs)

    def tearDown(self):
        self._tmp.cleanup()

    def archive_path(self, name="archive"):
        return self.root / name

    def manifest(self, archive: Path) -> dict:
        with open(archive / ARCHIVE_MANIFEST, "rb") as handle:
            return json.loads(handle.read().decode("utf-8"))


class CheckpointBasicTests(CheckpointTestBase):
    def test_archive_contains_cut_messages_and_verified_blobs(self):
        body_a = body_for("A", 4096)
        body_b = body_for("B", 8192)
        id_a = self.mailbox.submit(body_a, request_id="reqA")
        id_b = self.mailbox.submit(body_b)
        archive = checkpoint(self.mailbox, self.archive_path())

        self.assertTrue(archive.is_dir())
        manifest = self.manifest(archive)
        self.assertEqual(
            [m["id"] for m in manifest["messages"]], [id_a, id_b]
        )
        self.assertEqual(manifest["max_id"], id_b)
        entry = manifest["messages"][0]
        self.assertEqual(entry["size"], len(body_a))
        self.assertEqual(entry["digest"], hashlib.sha256(body_a).hexdigest())
        # The successful keyed binding is archived with its original id.
        binding = manifest["requests"][0]
        self.assertEqual(binding["request_id"], "reqA")
        self.assertEqual(binding["message_id"], id_a)
        # Bodies are present under the archive's own blob directory and match.
        for message, body in ((manifest["messages"][0], body_a),
                              (manifest["messages"][1], body_b)):
            stored = archive / ARCHIVE_BLOB_DIR / message["blob"]
            self.assertEqual(stored.read_bytes(), body)
        # No staging directory leaked next to the archive.
        self.assertFalse(
            any(p.name.startswith(".archive-") for p in self.root.iterdir())
        )

    def test_archive_is_self_contained_after_source_removal(self):
        body = body_for("standalone", 16 * 1024)
        mid = self.mailbox.submit(body, request_id="solo")
        archive = checkpoint(self.mailbox, self.archive_path())
        # Destroy every source artifact.
        shutil.rmtree(self.blobs)
        self.db.unlink()
        destination = self.root / "restored"
        restored = restore(archive, destination)
        self.assertEqual(restored.next(), (mid, body))

    def test_existing_archive_target_raises_file_exists(self):
        self.mailbox.submit(b"x", request_id="x")
        target = self.archive_path()
        target.mkdir()
        with self.assertRaises(FileExistsError):
            checkpoint(self.mailbox, target)

    def test_only_one_export_per_library_at_a_time(self):
        self.mailbox.submit(b"x" * 1024, request_id="x")
        entered = threading.Event()
        release = threading.Event()

        def hold():
            checkpoint(self.mailbox, self.archive_path("a1"),
                      after_cut=lambda: (entered.set(), release.wait(10)))

        worker = threading.Thread(target=hold)
        worker.start()
        self.assertTrue(entered.wait(10))
        try:
            with self.assertRaises(RuntimeError):
                checkpoint(self.mailbox, self.archive_path("a2"))
        finally:
            release.set()
            worker.join(10)
            self.assertFalse(worker.is_alive())

    def test_concurrent_confirmations_keep_cut_payloads_and_exclude_new(self):
        body_a = body_for("A", 2048)
        body_c = body_for("C", 1024)
        id_a = self.mailbox.submit(body_a, request_id="A")
        id_c = self.mailbox.submit(body_c, request_id="C")
        cut_taken = threading.Event()

        def during_cut():
            cut_taken.set()
            # Acknowledged after the cut: its payload must still be archived.
            self.assertTrue(self.mailbox.acknowledge(id_a))
            # Submitted after the cut must never enter the archive.
            self.mailbox.submit(b"later", request_id="later")
            # Collection while paused must spare the protected A payload.
            self.assertEqual(self.mailbox.collect(), ())

        archive = checkpoint(self.mailbox, self.archive_path(),
                             after_cut=during_cut)
        self.assertTrue(cut_taken.is_set())
        manifest = self.manifest(archive)
        self.assertEqual([m["id"] for m in manifest["messages"]], [id_a, id_c])
        restored = restore(archive, self.root / "out")
        # A is restored even though the source had already acknowledged it.
        self.assertEqual(restored.next(), (id_a, body_a))
        restored.acknowledge(id_a)
        self.assertEqual(restored.next(), (id_c, body_c))

    def test_acknowledged_binding_is_archived_but_unpublished_is_not(self):
        body_h = body_for("H", 512)
        id_h = self.mailbox.submit(body_h, request_id="H")
        self.mailbox.acknowledge(id_h)
        # An unpublished request leaves only a pending binding row.
        self._insert_pending_request("pending1", b"pending-body")
        archive = checkpoint(self.mailbox, self.archive_path())
        manifest = self.manifest(archive)
        self.assertEqual(manifest["messages"], [])
        self.assertEqual(manifest["max_id"], id_h)
        keys = [r["request_id"] for r in manifest["requests"]]
        self.assertEqual(keys, ["H"])
        self.assertNotIn("pending1", keys)

    def _insert_pending_request(self, key: str, body: bytes) -> None:
        blob_key = request_blob_key(key)
        with self.mailbox._write_tx() as db:
            db.execute(
                "INSERT INTO requests (request_key, blob_key, size, digest, "
                "message_id, transport, pid, starttime, created_at, updated_at) "
                "VALUES (?,?,?,?,NULL,'local',0,NULL,0,0)",
                (key, blob_key, len(body), hashlib.sha256(body).digest()),
            )

    def test_collect_reaps_dead_export_protection_and_hidden_stage(self):
        body = body_for("Z", 1024)
        mid = self.mailbox.submit(body, request_id="Z")
        target = self.archive_path()
        stage = self.root / ".archive-zombie-stage"
        stage.mkdir()
        blob_key = request_blob_key("Z")
        # Simulate a SIGKILLed exporter: a durable export row owned by a
        # nonexistent pid, a protected key and a left-behind staging dir.
        with self.mailbox._write_tx() as db:
            cursor = db.execute(
                "INSERT INTO checkpoint_exports "
                "(archive, stage, pid, starttime, created_at) "
                "VALUES (?,?,999999,NULL,0)",
                (str(target), str(stage)),
            )
            export_id = int(cursor.lastrowid)
            db.execute(
                "INSERT INTO checkpoint_protected (export_id, blob_key) "
                "VALUES (?,?)",
                (export_id, blob_key),
            )
        # The message is still live, so its blob stays; the dead export's
        # metadata protection and staging directory are reclaimed.
        self.assertEqual(self.mailbox.collect(), ())
        self.assertFalse(stage.exists())
        with self.mailbox._connect() as db:
            self.assertIsNone(
                db.execute("SELECT id FROM checkpoint_exports").fetchone()
            )
        # A fresh export can now use the same final path successfully.
        archive = checkpoint(self.mailbox, target)
        self.assertTrue(archive.is_dir())
        self.assertEqual(
            self.manifest(archive)["messages"][0]["id"], mid
        )

    def test_missing_local_payload_raises_unreadable_and_no_final_archive(self):
        mid = self.mailbox.submit(b"vanish" * 100, request_id="v")
        target = self.archive_path()

        def remove_body():
            for blob in self.blobs.glob("*.blob"):
                blob.unlink()

        with self.assertRaises(UnreadablePayload) as ctx:
            checkpoint(self.mailbox, target, after_cut=remove_body)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertFalse(target.exists())
        # The failed export released its protection; collect runs cleanly and
        # a retry at the same path works once the bytes are back.
        self.assertEqual(self.mailbox.collect(), ())
        self.mailbox._local_store_atomic(
            request_blob_key("v"), b"vanish" * 100
        )
        archive = checkpoint(self.mailbox, target)
        self.assertTrue(archive.is_dir())


class RemoteCheckpointTests(CheckpointTestBase):
    def start_service(self):
        self.svc_dir = self.root / "service-blobs"
        self.server = build_server(self.svc_dir, 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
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

    def test_remote_payload_is_copied_into_archive_and_works_offline(self):
        self.start_service()
        body = body_for("remote", 64 * 1024)
        mid = self.remote.submit(body, request_id="remote1")
        archive = checkpoint(self.remote, self.archive_path())
        entry = self.manifest(archive)["messages"][0]
        self.assertEqual(entry["transport"], "http")
        # The archive carries its own local copy of the remote bytes.
        self.assertEqual(
            (archive / ARCHIVE_BLOB_DIR / entry["blob"]).read_bytes(), body
        )
        self._stop_server()
        restored = restore(archive, self.root / "out")
        self.assertEqual(restored.next(), (mid, body))

    def test_offline_service_during_export_raises_unreadable(self):
        self.start_service()
        mid = self.remote.submit(b"remote-body" * 64, request_id="offline")

        def stop_service():
            self._stop_server()

        with self.assertRaises(UnreadablePayload) as ctx:
            checkpoint(self.remote, self.archive_path(), after_cut=stop_service)
        self.assertEqual(ctx.exception.message_id, mid)
        self.assertFalse(self.archive_path().exists())


class RestoreReceiptTests(CheckpointTestBase):
    def setUp(self):
        super().setUp()
        self.body_a = body_for("A", 3000)
        self.body_b = body_for("B", 2000)
        self.body_c = body_for("C", 1000)
        self.id_a = self.mailbox.submit(self.body_a, request_id="A")
        self.id_b = self.mailbox.submit(self.body_b, request_id="B")
        self.id_c = self.mailbox.submit(self.body_c, request_id="C")
        self.body_h = body_for("H", 700)
        self.id_h = self.mailbox.submit(self.body_h, request_id="H")
        self.mailbox.acknowledge(self.id_h)
        self.archive = checkpoint(self.mailbox, self.archive_path())

    def _receipt_dir(self) -> Path:
        receipts = self.root / "deliveries"
        receipts.mkdir()
        return receipts

    def test_restore_without_receipts_brings_back_every_cut_message(self):
        restored = restore(self.archive, self.root / "restored")
        self.assertEqual(restored.next(), (self.id_a, self.body_a))
        restored.acknowledge(self.id_a)
        self.assertEqual(restored.next(), (self.id_b, self.body_b))
        restored.acknowledge(self.id_b)
        self.assertEqual(restored.next(), (self.id_c, self.body_c))
        restored.acknowledge(self.id_c)
        self.assertIsNone(restored.next())

    def test_matching_receipts_skip_redelivery_and_replay_returns_old_id(self):
        receipts = self._receipt_dir()
        (receipts / f"{self.id_c}.msg").write_bytes(self.body_c)
        # A delivery beyond the cut only lifts the id floor.
        later_id = self.id_c + 5
        (receipts / f"{later_id}.msg").write_bytes(b"post-cut")
        restored = restore(
            self.archive, self.root / "restored", receipts=receipts
        )
        # C is absent from the restored queue.
        self.assertEqual(restored.next(), (self.id_a, self.body_a))
        restored.acknowledge(self.id_a)
        self.assertEqual(restored.next(), (self.id_b, self.body_b))
        restored.acknowledge(self.id_b)
        self.assertIsNone(restored.next())
        # Old successful request H replays to its original id even though its
        # message row was acknowledged before the cut.
        self.assertEqual(
            restored.submit(self.body_h, request_id="H"), self.id_h
        )
        # New ids must beat both the cut max and the post-cut receipt id.
        new_id = restored.submit(b"fresh", request_id="fresh")
        self.assertGreater(new_id, later_id)
        self.assertGreater(new_id, self.id_h)

    def test_mismatched_receipt_raises_invalid_receipt_and_hides_target(self):
        receipts = self._receipt_dir()
        bad = bytearray(self.body_c)
        bad[0] ^= 0xFF
        (receipts / f"{self.id_c}.msg").write_bytes(bytes(bad))
        target = self.root / "restored"
        with self.assertRaises(InvalidReceipt) as ctx:
            restore(self.archive, target, receipts=receipts)
        self.assertEqual(ctx.exception.message_id, self.id_c)
        self.assertIsInstance(ctx.exception, ValueError)
        self.assertFalse(target.exists())
        # Repair the receipt and retry the same destination successfully.
        (receipts / f"{self.id_c}.msg").write_bytes(self.body_c)
        restored = restore(self.archive, target, receipts=receipts)
        self.assertTrue((target / "queue.db").is_file())
        ids = []
        while True:
            head = restored.next()
            if head is None:
                break
            ids.append(head[0])
            restored.acknowledge(head[0])
        self.assertEqual(ids, [self.id_a, self.id_b])

    def test_wrong_length_receipt_is_invalid(self):
        receipts = self._receipt_dir()
        (receipts / f"{self.id_c}.msg").write_bytes(self.body_c + b"x")
        with self.assertRaises(InvalidReceipt) as ctx:
            restore(self.archive, self.root / "out", receipts=receipts)
        self.assertEqual(ctx.exception.message_id, self.id_c)

    def test_existing_destination_raises_file_exists(self):
        target = self.root / "restored"
        target.mkdir()
        with self.assertRaises(FileExistsError):
            restore(self.archive, target)

    def test_receipt_namespace_rules(self):
        receipts = self._receipt_dir()
        # Leading-zero and non-numeric names are ignored as non-receipts.
        (receipts / f"0{self.id_c}.msg").write_bytes(self.body_c)
        (receipts / "notes.txt").write_bytes(b"ignore me")
        restored = restore(
            self.archive, self.root / "restored", receipts=receipts
        )
        # C still restored because no valid receipt matched it.
        head = restored.next()
        self.assertEqual(head[0], self.id_a)


class ArchiveIntegrityTests(CheckpointTestBase):
    def test_tampered_archive_blob_fails_restore_without_target(self):
        self.mailbox.submit(b"integrity" * 500, request_id="i")
        archive = checkpoint(self.mailbox, self.archive_path())
        blob = next((archive / ARCHIVE_BLOB_DIR).glob("*.blob"))
        original = blob.read_bytes()
        broken = bytearray(original)
        broken[0] ^= 0xFF
        blob.write_bytes(bytes(broken))
        target = self.root / "restored"
        with self.assertRaises((ValueError, UnreadablePayload)):
            restore(archive, target)
        self.assertFalse(target.exists())

    def test_manifest_with_unknown_format_fails(self):
        self.mailbox.submit(b"f", request_id="f")
        archive = checkpoint(self.mailbox, self.archive_path())
        manifest_path = archive / ARCHIVE_MANIFEST
        manifest = json.loads(manifest_path.read_text())
        manifest["format"] = "something-else"
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaises(ValueError):
            restore(archive, self.root / "out")

    def test_missing_manifest_fails(self):
        self.mailbox.submit(b"f", request_id="f")
        archive = checkpoint(self.mailbox, self.archive_path())
        (archive / ARCHIVE_MANIFEST).unlink()
        with self.assertRaises(ValueError):
            restore(archive, self.root / "out")

    def test_extra_blob_in_archive_fails_consistency_check(self):
        self.mailbox.submit(b"f", request_id="f")
        archive = checkpoint(self.mailbox, self.archive_path())
        (archive / ARCHIVE_BLOB_DIR / ("a" * 32 + ".blob")).write_bytes(b"x")
        with self.assertRaises(ValueError):
            restore(archive, self.root / "out")

    def test_restored_database_uses_correct_autoincrement_floor(self):
        first = self.mailbox.submit(b"one", request_id="one")
        second = self.mailbox.submit(b"two", request_id="two")
        self.mailbox.acknowledge(second)
        archive = checkpoint(self.mailbox, self.archive_path())
        restored = restore(archive, self.root / "out")
        with sqlite3.connect(restored.path) as db:
            seq = db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='messages'"
            ).fetchone()[0]
        self.assertEqual(seq, second)
        new_id = restored.submit(b"three", request_id="three")
        self.assertGreater(new_id, second)
        self.assertGreater(new_id, first)


if __name__ == "__main__":
    unittest.main(verbosity=2)
