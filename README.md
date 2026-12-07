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

## Multi-process delivery pool (`DeliveryPool`)

`DeliveryPool` adds a shared byte budget and durable claim/token state on the
same SQLite database, so several downstream worker processes can consume one
library together. Every process that works the library constructs a pool with
the same `outdir`, `byte_limit` and a clock from the same source:

```python
from blobqueue import DeliveryPool

pool = DeliveryPool(mailbox, "/var/lib/blobqueue/deliveries", 14 * 1024 * 1024)
claim = pool.reserve("worker-7", ttl=300)   # -> (id, token, size) or None
if claim is not None:
    message_id, token, size = claim
    path = pool.deliver(message_id, token, after_publish=handle_file)
    # path == Path("/var/lib/blobqueue/deliveries/<id>.msg"); message acknowledged
```

Contract:

- `DeliveryPool(mailbox, outdir, byte_limit, clock=None)`: `byte_limit` is a
  positive integer number of bytes; `clock` defaults to Unix integer seconds
  (`int(time.time())`) and tests may inject any callable returning a shared,
  non-decreasing integer clock (for example one backed by a file or a
  `multiprocessing.Value`). The pool is the sole manager of `outdir`; final
  files are exactly `outdir/<id>.msg` (at most 100 000 deliveries).
- `reserve(worker, ttl)` only judges claim state and sizes, never reads the
  body. `worker` is 1–64 ASCII alphanumeric and `ttl` an integer in 1–3600;
  invalid arguments raise `ValueError`. Each worker holds at most one valid
  claim. The pool deducts the sizes of all incomplete, unexpired claims (and
  of published-but-unconfirmed deliveries), then picks the smallest
  unclaimed id whose size fits the remaining budget; oversized messages are
  skipped. It returns `(id, token, size)` or `None`.
- A claim expires when the clock reaches `claimed_at + ttl`; its bytes are
  released and a message whose delivery result was never submitted can be
  re-assigned with a fresh random token. The previous token then has no
  authority. Claim and quota state live in the `delivery_claims` table, so
  concurrency and reopen share ownership and budget.
- `deliver(id, token, after_publish=None)` streams the payload in 64 KiB
  chunks (a 16 MiB body adds under ~0.2 MiB of traced peak in the deliver call),
  verifying length and SHA-256, writes a hidden staging file and atomically
  publishes the **complete** final name via a no-overwrite hard link. Only the
  current unexpired token can make the first publication; stale, mismatched or
  expired tokens return `None`. Metadata transactions are short and are never
  held across the download, the body write or `after_publish`.
- Size/SHA-256 mismatch, a missing payload or an offline payload service raise
  `UnreadablePayload(id)`; the message and its claim are preserved, no final
  file exists and the still-valid token can retry.
- `after_publish(path)` runs only after `outdir/<id>.msg` is first visible and
  before the message is confirmed. If the process dies (or the callback
  raises) after visibility, the message is never dispatched again even when
  the token expires; reopening and calling `deliver(id, the_successful_token)`
  returns the same path and completes confirmation without re-reading the
  payload or running the callback again. Any other token returns `None`.
- While the pool is enabled it owns claiming and confirmation; the legacy
  `Mailbox.next` remains a read-only, checksum-verifying observation call and
  the old local/remote production entries (`submit` with or without
  `request_id`) are unchanged. Without a `DeliveryPool`, the legacy usage is
  exactly as before.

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

The DeliveryPool unit suite (validation, quota/skip/expiry, token fencing,
restart recovery, corruption retry, remote transport and the tracemalloc
16 MiB bound) runs with the same `unittest` discovery. A full cross-process
acceptance simulation of the 14 MiB A(10 remote)/B(12 local)/C(4 local)
scenario - real `blobservice` subprocess, a pause-capable held-GET server,
shared file clock, SIGKILL in `after_publish`, offline reopen and corruption
retry - is at `/workspace/selftest/run_acceptance.py` (helper workers in
`pool_worker.py`, held server in `held_get_server.py`, 16-process reserve
stress in `stress_reserve.py`):

```sh
python3 -B /workspace/selftest/run_acceptance.py     # 36 checks, prints ACCEPTANCE OK
python3 -B /workspace/selftest/stress_reserve.py
```

The earlier end-to-end acceptance simulation for the baseline queue (real
`blobservice` subprocess, a pause-capable forwarding proxy, and independent
worker processes covering orphan reclamation, paused receipts, concurrent
acknowledge/collect and offline replay) lives outside the package at
`/workspace/selftest/` as well.
