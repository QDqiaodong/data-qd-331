"""Queue metadata in SQLite and deliver large message bodies from local files."""
import hashlib
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
import uuid


MAX_BODY = 16 * 1024 * 1024


class UnreadablePayload(OSError):
    pass


class Mailbox:
    def __init__(self, path, blobs):
        self.path = path
        self.blobs = Path(blobs)
        self.blobs.mkdir(exist_ok=True)
        with self._write() as db:
            db.execute('CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY AUTOINCREMENT, '
                       'file TEXT UNIQUE NOT NULL, size INTEGER NOT NULL, digest BLOB NOT NULL)')

    @contextmanager
    def _write(self):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    def submit(self, body):
        if not isinstance(body, bytes) or len(body) > MAX_BODY:
            raise ValueError('expected bytes within the payload limit')
        filename = uuid.uuid4().hex + '.blob'
        target = self.blobs / filename
        staged = None
        try:
            with NamedTemporaryFile(dir=self.blobs, prefix='.incoming-', delete=False) as output:
                staged = Path(output.name)
                output.write(body)
                output.flush()
                os.fsync(output.fileno())
            with self._write() as db:
                os.link(staged, target)
                result = db.execute('INSERT INTO messages (file,size,digest) VALUES (?,?,?)',
                                    (filename, len(body), hashlib.sha256(body).digest())).lastrowid
            return result
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)

    def next(self):
        with self._write() as db:
            row = db.execute('SELECT id,file,size,digest FROM messages ORDER BY id LIMIT 1').fetchone()
            if row is None:
                return None
            message, filename, size, digest = row
            try:
                with (self.blobs / filename).open('rb') as stream:
                    data = stream.read(size + 1)
            except OSError as error:
                raise UnreadablePayload(message) from error
            if len(data) != size or hashlib.sha256(data).digest() != digest:
                raise UnreadablePayload(message)
            return message, data

    def acknowledge(self, message):
        with self._write() as db:
            return bool(db.execute('DELETE FROM messages WHERE id=?', (message,)).rowcount)

    def collect(self):
        """Remove only unreferenced finished blobs belonging to this mailbox."""
        removed = []
        with self._write() as db:
            active = {row[0] for row in db.execute('SELECT file FROM messages')}
            for blob in sorted(self.blobs.glob('*.blob')):
                stem = blob.stem
                if (len(stem) == 32 and all(c in '0123456789abcdef' for c in stem)
                        and blob.name not in active):
                    blob.unlink()
                    removed.append(blob.name)
        return tuple(removed)
