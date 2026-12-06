import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from blobqueue import Mailbox


class MailboxTests(unittest.TestCase):
    def test_delivery_corruption_and_collection(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp)), (131072, 1, None))

    def test_failed_reference_insertion_leaves_only_a_collectable_blob(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            store = Mailbox(root / 'state.db', root / 'blobs')
            with closing(sqlite3.connect(store.path)) as db, db:
                db.execute("CREATE TRIGGER reject BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT, 'reject'); END")
            with self.assertRaises(sqlite3.IntegrityError):
                store.submit(b'bytes')
            self.assertIsNone(store.next())
            self.assertEqual(len(list(store.blobs.iterdir())), 1)
            self.assertEqual(len(store.collect()), 1)
            self.assertEqual(list(store.blobs.iterdir()), [])
