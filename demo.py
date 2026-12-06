from pathlib import Path
from tempfile import TemporaryDirectory

from blobqueue import Mailbox, UnreadablePayload


def exercise(root):
    db, blobs = root / 'inbox.db', root / 'blobs'
    mailbox = Mailbox(db, blobs)
    data = b'x' * 131072
    first = mailbox.submit(data)
    blob, = blobs.glob('*.blob')
    assert Mailbox(db, blobs).next() == (first, data)
    assert mailbox.collect() == ()
    blob.write_bytes(b'broken')
    try:
        mailbox.next()
    except UnreadablePayload as error:
        assert error.args == (first,)
    else:
        raise AssertionError('damaged payload returned')
    assert mailbox.acknowledge(first)
    return len(data), len(mailbox.collect()), mailbox.next()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp)) == (131072, 1, None)
        print('payload_bytes=131072 corrupt_read=rejected acknowledged_collected=1')
