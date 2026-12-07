# File-backed large-message queue with an independent HTTP payload service

`Mailbox.submit` puts payload bytes in a dedicated payload store and stores the
file identity, size and checksum in a durable SQLite message reference.
`next` resolves the oldest reference and checks the complete payload. Missing or
altered payloads fail with the affected message number and leave the queue
unchanged. `acknowledge` removes a reference (metadata only, works offline),
and `collect` removes unused finalized payloads from both the local directory
and the remote service, including files left by an interrupted metadata write
or a killed producer. The producer, reader and collector serialize on the
metadata database; no SQLite transaction is held while waiting on payload I/O.

## HTTP payload service (`blobservice`)

The standard-library service serves one exclusive directory per library:

```sh
python3 -m blobservice DIR PORT
```

It binds to `127.0.0.1` only and keeps serving the same `DIR` across restarts
(a `flock` on `DIR/.blobservice.lock` prevents two processes serving one
directory). Payload keys are exactly 32 lowercase hex characters plus
`.blob` (the same namespace as `uuid4().hex`).

| Method | Path                 | Behavior |
|--------|----------------------|----------|
| `GET`  | `/blobs`             | JSON array of keys fully landed on disk (sorted) |
| `PUT`  | `/blobs/<key>`       | Upload bytes; `204` on success, including same-key/same-content retries; `409` for same key with different content; `413` over 16 MiB |
| `GET`  | `/blobs/<key>`       | `200` with the bytes, or `404` |
| `DELETE` | `/blobs/<key>`    | `204` when deleted, `404` when already missing |

Uploads are spooled to a hidden `.upload-*.part` file in `DIR`, fsynced and
atomically renamed to the final key, so a disconnected half upload never
appears under its key and its spool file is removed (stale spools are cleaned
on startup). The directory and metadata structures support up to 100 000
payloads/request keys.

## Mailbox API

```python
from blobqueue import Mailbox, UnreadablePayload

# Legacy local-only usage (old calls and old databases keep working):
mailbox = Mailbox("inbox.db", "blobs")
message_id = mailbox.submit(body)          # random <uuid32>.blob file
mailbox.next()                              # -> (id, bytes) or None
mailbox.acknowledge(message_id)
mailbox.collect()                           # -> sorted tuple of deleted keys

# Remote mode: point the same queue at a blobservice.
remote = Mailbox("inbox.db", "blobs", payload_url="http://127.0.0.1:8765")
message_id = remote.submit(body, request_id="order-42")
```

`request_id` is 1–64 ASCII alphanumeric characters. It is bound on first use to
the payload length and SHA-256 in the `requests` table (up to 100 000 keys per
library, including acknowledged ones). The blob key is derived deterministically
from the request key (`blobqueue.request_blob_key`).

Idempotency rules:

- Same `request_id` + same content, concurrently or after a restart, publishes
  at most one message; every retry returns the original message id. The id is
  retained in the binding even after `acknowledge` deletes the message row and
  even when the payload service is unreachable, so replaying a successful
  request is offline-safe.
- Same `request_id` with different content raises `ValueError` (as does an
  invalid key or an over-limit/non-bytes body).
- A message is published only after the successful PUT receipt and a
  checksum-verified readback GET. An unfinished request occupies no FIFO slot.
- A failed upload raises `OSError`; retrying the same `request_id` resumes the
  idempotent upload and then publishes.

`next` re-checks the head after payload I/O: if another process acknowledged
that head while the read was in flight, it re-judges and delivers the current
head instead of the stale message. A head whose payload is missing, corrupt or
the service is offline raises `UnreadablePayload(id)` (an `OSError` subclass)
with the reference and FIFO order preserved.

`collect` protects every key with a durable pending binding whose owner
process is still alive (identity-checked via `/proc/<pid>/stat` start time),
so an overlapping upload can still finish; a killed producer's stale pending
key is reclaimed as an orphan. Remote deletion/list failures raise `OSError`
and the call is safely rerunnable.

Use one database and its own protected blob directory (POSIX filesystem with
hard links for the legacy insert path). The caller coordinates ownership of
the oldest message.

## Run locally

Python 3.9+ with the standard library. The synthetic demo uses a 128 KiB body
and deliberately alters its stored file.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

Expected demonstration output

```text
payload_bytes=131072 corrupt_read=rejected acknowledged_collected=1
```

A full end-to-end acceptance simulation (real `blobservice` subprocess, a
pause-capable forwarding proxy, and independent worker processes covering
orphan reclamation, paused receipts, concurrent acknowledge/collect and
offline replay) lives outside the package at `/workspace/selftest/`.
