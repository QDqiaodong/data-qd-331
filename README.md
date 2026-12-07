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
| `GET`  | `/blobs/<key>`       | `200` with the bytes, or `404`; honors a standard single `Range: bytes=start-end` |
| `DELETE` | `/blobs/<key>`    | `204` when deleted, `404` when already missing |

Uploads are spooled to a hidden `.upload-*.part` file in `DIR`, fsynced and
atomically renamed to the final key, so a disconnected half upload never
appears under its key and its spool file is removed (stale spools are cleaned
on startup). The directory and metadata structures support up to 100 000
payloads/request keys.

### Online storage evacuation (`BlobServiceServer.evacuate`)

Duty staff can move a live library from an old directory onto a fresh disk
without taking the HTTP service down. Callers keep using the same address and
the same object keys:

```python
server.evacuate(target, after_copy=None)   # -> the target directory's Path
```

- `target` is another **existing, empty-on-first-use, exclusive** directory; a
  different filesystem is supported. At most one evacuation runs at a time: a
  different target or a second concurrent attempt raises `ValueError`; the same
  target resumes an interrupted attempt, and retrying an already-finished
  target simply returns its `Path`.
- Each key is streamed to a hidden staging file on the target, fsynced, then
  fully re-read and byte-compared against the source; only a completely
  verified replica takes its final name and (after the optional callback)
  takes part in serving. The 100 000-object and 16 MiB-per-object limits are
  unchanged.
- Foreground writes and deletes are mirrored onto the target inside the same
  short commit section as the source change, so a deleted key never
  resurrects from a background replica and a same-key rewrite always wins
  over a stale in-flight copy. Same-content PUT still answers `204`,
  different content `409`; after a DELETE the key answers `404` and may then
  be rewritten with different bytes. `GET /blobs` lists exactly the currently
  existing keys once each, and ordinary GET, Range and batched block reads
  always return one complete version of the requested key.
- `after_copy(key)` is an optional test callback invoked after a background
  copy of `key` is fully verified and before that replica participates in
  serving. No lock that can block HTTP traffic is held while it runs or while
  the body is copied: reads and writes of the same key and every other key
  keep progressing while it is paused.
- A durable append-only journal lives under
  `target/.blobservice-evac/journal.jsonl`, with a pointer in the source
  directory. If the process is killed mid-move (both disks still present),
  restarting the service on the **old** directory immediately restores every
  confirmed write and delete with no evacuation rerun; passing the same
  target to `evacuate` again (or letting the service auto-resume it) reuses
  verified replicas and finishes the job. A failed I/O or callback step
  raises `OSError`, demotes every promoted replica, preserves all successful
  HTTP operations and is safely retryable.
- Success is returned only after every target replica is re-verified against
  the live key set and the running server has switched its authoritative
  directory to the target. The old directory can then be unmounted; a service
  started on the target alone serves the identical keys and bytes, including
  any indexed `Mailbox` sparse-range reads (the block index never needs
  rebuilding because keys and bytes do not change).

### HTTP Range support and the block-batch protocol

`GET /blobs/<key>` implements the standard single-range form
`Range: bytes=start-end` (the endpoints are a **closed** interval):

- a valid range answers `206` with `Content-Range: bytes <start>-<end>/<size>`
  and `Content-Length: end-start+1`;
- an `end` past EOF is clamped to the last byte;
- a `start` at or past EOF answers `416` with `Content-Range: bytes */<size>`;
- an open-ended `bytes=start-` and a suffix `bytes=-n` are also accepted;
- no `Range` header keeps the original `200` full-body behavior (responses now
  carry `Accept-Ranges: bytes`).

The verifiable range client does not fetch one HTTP request per block group.
Because its index format and verification protocol are implementation-defined
and the library/service are upgraded together, the service additionally
serves a private one-request batch endpoint used by `Mailbox.read_ranges`:

```
GET /blobs/<key>/blocks?indices=0,3,7
```

It returns the current bytes of the sorted unique aligned 64 KiB blocks
concatenated in request order (each block's length is deterministic from the
file size), with `X-Block-Protocol: blobqueue-blocks-v1`.  One `read_ranges`
call therefore issues exactly one HTTP request even when the intervals span
many disjoint block groups, and the response body is exactly the deduplicated
touched block bytes (plus a few hundred bytes of headers), staying within the
contract of touched-block bytes + 32 KiB on the wire.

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

## Verifiable range reads for large messages

Duty tools often need only a few offsets of a 16 MiB message; downloading the
whole body is too expensive, and a bad block outside the requested offsets
must not hide the intact bytes the operator asked for.  The range index is
built on demand by the caller and works for local files, HTTP bodies and
existing libraries/databases (the index table is created automatically when
an old queue database is opened).

```python
from blobqueue import Mailbox, PayloadNotIndexed, UnreadablePayload

mailbox = Mailbox("inbox.db", "blobs", payload_url="http://127.0.0.1:8765")
message_id = mailbox.submit(b"..." * 1_000_000, request_id="order-42")

mailbox.index_payload(message_id)          # -> None; durable, survives reopen
fragments = mailbox.read_ranges(
    message_id,
    [(65535, 65537), (1_000_000, 1_000_040), (0, 16)],
)                                          # -> tuple[bytes, ...] in call order
```

Contract:

- Payloads are divided into aligned, zero-based 64 KiB blocks (the last block
  is short when `size` is not a multiple of 64 KiB).  `index_payload(id)`
  streams the **complete current body**, checks it against the message row's
  length and SHA-256, records one SHA-256 per block in a durable
  `payload_indexes` row keyed by message identity (with the row size/digest
  bound to the message), and only then makes the index usable.  Success
  returns `None`; reopening the database keeps the index.
- `index_payload` on a missing message raises `KeyError(id)`.  A present
  message whose complete body cannot be verified (missing, altered, truncated
  or the service offline) raises `UnreadablePayload(id)` on both first builds
  and rebuilds.  A failed first build leaves the message unindexed; a failed
  rebuild leaves the previous index (and its verified fragments) intact.
  At most 4096 **still-queued** messages may be indexed at once; rebuilding
  an existing index is not counted as a new slot, and acknowledging a message
  frees its slot.  Each message still obeys the 16 MiB cap.
- `read_ranges(id, ranges)` takes 1–16 half-open integer intervals
  `(start, end)` with `0 <= start < end <= size`; intervals are returned in
  call order as `tuple[bytes, ...]`, may overlap, and the sum of fragment
  lengths is at most 1 MiB.  Any invalid interval/count/total raises
  `ValueError`.
- At call start, an acknowledged or nonexistent message raises
  `KeyError(id)`; a message without a usable index raises
  `PayloadNotIndexed(id)` (a `LookupError` subclass).
- The call reads the **current** payload and verifies every touched block
  against the index before assembling the result.  A missing, changed or
  unverifiable requested block, or an offline service, raises
  `UnreadablePayload(id)` and the whole call returns no fragments.  Blocks
  outside the request are never read, so corruption there does not affect the
  result.  Range reads never acknowledge the message; a concurrent
  acknowledgement during the read is treated as happening after it.
- In remote mode all touched blocks are fetched with a single batched
  `GET /blobs/<key>/blocks` request (at most two HTTP requests per call by
  contract); the response's on-wire size (status line, headers and body,
  including any evidence) is at most the deduplicated touched-block bytes plus
  32 KiB.  The index never stores a copy of the body that could be answered
  from.  `Mailbox.next` is unchanged and still verifies the entire head.

`test_range_reads.py` covers the contract (local and in-process HTTP
transports, boundary/overlap/out-of-order reads, reopen, validation,
corruption isolation, rebuild retention, the 4096 bound and the standard
Range protocol).  A real-subprocess acceptance that publishes and indexes a
16 MiB message, restarts queue and service, measures request/wire counts
through a counting proxy and walks every corruption/restore step lives at
`/workspace/verify/run_range_acceptance.py` (`python3 -B` on that file prints
`RANGE ACCEPTANCE OK`).

## Online quarantine and payload repair

A duty operator can take one suspicious message out of normal consumption,
let other messages keep flowing, and then rebuild its body from independent
local mirrors while the original message identity is preserved.

```python
mailbox.quarantine(message_id)            # True / False (missing id)
mailbox.repair_payload(message_id, ["/mnt/mirror-1", "/mnt/mirror-2"],
                       before_install=notify_ops)
```

`quarantine(id)`:

- An existing message is quarantined and `True` returned; repeated calls stay
  `True`; a nonexistent id returns `False`.  The state is durable in the queue
  database and shared across processes and reopen.
- `next` returns the oldest still-*unquarantined* message in the original FIFO
  order, and `DeliveryPool.reserve` only considers unquarantined messages.
- A claim whose final `<id>.msg` is not yet visible is revoked: its bytes are
  released from the budget, its token loses authority and a late
  `deliver(id, token)` returns `None` without creating a final file or running
  `after_publish`.  If the complete final file is already visible and merely
  awaiting confirmation, `quarantine` returns `False` and the successful token
  can still confirm the delivery.
- Diagnostics keep working: `read_ranges` still reads the quarantined payload
  and `acknowledge` still removes it.  Quarantine is current-library operating
  state; `checkpoint` still archives the message as a normal pending one.

`repair_payload(id, replicas, before_install=None)`:

- `replicas` is 1-4 local mirror file paths holding candidate bytes of the
  same message.  Each aligned 64 KiB block (including the short final block)
  is checked against the durable index recorded by a previous successful
  `index_payload`; the body is assembled from the first trusted copy of every
  block, then its length and whole-body SHA-256 are checked.  Mirrors may be
  missing, truncated or contain bad blocks as long as **every** block has at
  least one trusted copy.  Mirrors are only read (never modified), at most the
  original body length each.
- Invalid arguments or a message that is not quarantined raise `ValueError`;
  a missing message raises `KeyError(id)`; a missing/mismatched index raises
  `PayloadNotIndexed(id)`; a body that cannot be assembled raises
  `UnreadablePayload(id)`.  The last two leave the quarantine in place.
- `before_install()` (optional) runs after the complete candidate verified and
  before the target payload is touched.  Other processes may submit, reserve,
  acknowledge and consume while it (or a target transfer) waits.  The full new
  body is installed in one atomic step, and the quarantine is lifted only
  after the original local store or HTTP service can serve the correct
  bytes.  A target I/O or verification failure raises `OSError`, keeps the
  quarantine and is safely retryable.  If the message was acknowledged while
  the hook ran, `False` is returned and it is never resurrected.
- The original id, FIFO order, successful `request_id` binding and existing
  range index are preserved; revoked tokens stay invalid, and a message
  acknowledged after repair is still reclaimed by the original `collect`.
  The caller serializes quarantine/repair of one message; unrelated normal
  operations run concurrently.

## Online disaster-recovery checkpoint and restore

`checkpoint(mailbox, archive, after_cut=None)` exports one consistent metadata
cut of a live library to a self-contained directory on independent media.
`archive` must not yet exist (an existing target raises `FileExistsError`),
and at most one export per library can run at a time. The cut fixes, in a
single short SQLite transaction:

- the ids, FIFO order, length and SHA-256 of every unacknowledged message;
- the highest message id ever allocated at cut time;
- every successful `request_id` binding with its blob key, length, digest and
  original message id, including bindings whose message was already
  acknowledged. Unpublished (still in-flight) requests are not exported, and
  neither are `DeliveryPool` consumer claim tokens.

Each cut payload is then streamed in 64 KiB chunks from the local directory or
the HTTP service into the hidden staging archive and verified against the cut
length/digest. The final directory appears only after **all** cut payloads
verify, via an atomic no-replace rename, so an interrupted export is never
visible under its final name. A missing, corrupt or offline body raises
`UnreadablePayload(id)`; the archive can be used without the source library or
payload service afterwards. The optional `after_cut()` runs after the cut is
fixed and before the first cut body is read, with no SQLite transaction held:
independent processes may submit, acknowledge, deliver and collect while it or
a remote download is waiting. Acknowledgements after the cut cannot remove a
payload the export still needs (the export registers durable
`checkpoint_protected` rows), post-cut messages never enter the archive, and
unprotected orphans remain collectable.

If the export process is killed, its staging directory stays hidden; the next
`collect` detects the dead owner (pid + start time), removes the staging
directory and its protection rows, and `collect` still returns the keys it
actually deleted. The same archive path can then be retried.

`restore(archive, destination, receipts=None)` rebuilds a local `Mailbox`
opened at `destination/queue.db` with bodies under `destination/blobs`. The
destination must not exist; every archived body is re-verified and the
manifest is checked for internal consistency (format, unique/ordered ids,
digests, blob set equality), and any incomplete or inconsistent archive raises
`ValueError` with no destination left behind.

`receipts` is an optional, same-source `DeliveryPool` delivery directory kept
quiescent during the call. For a message present in the cut, a same-id
`<id>.msg` whose length and SHA-256 match means it was already delivered: it is
omitted from the restored queue and never redelivered. A receipt that exists
but does not match raises `InvalidReceipt(id)` (a `ValueError` subclass) — it
is never silently skipped nor re-enqueued; after repairing the file the same
destination path can be retried. Receipt names that are not standard decimal
positive integers (`<id>.msg`, no leading zeros) are ignored as non-receipts.
Receipts beyond the cut do not add messages or requests; they only lift the
restored library's id lower bound. New ids are allocated above the cut's
highest id, every archived request binding id and every well-formed receipt id
(up to the signed 64-bit SQLite integer ceiling). Replaying an archived
successful `request_id` — even one whose message is absent from the restored
queue — returns its original id. Restore only reads the archive and the
receipt directory.

```python
from blobqueue import checkpoint, restore, InvalidReceipt, UnreadablePayload

archive = checkpoint(mailbox, "/media/dr/queue-2026-12-07")
# ... source library lost ...
restored = restore(archive, "/var/lib/blobqueue/recovered",
                   receipts="/var/lib/downstream/deliveries")
```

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
16 MiB bound), the checkpoint/restore unit suite (consistent cuts,
post-cut acknowledgement/delivery, protection, receipts, archive integrity
and id floors), and the quarantine/repair suites (`test_quarantine_repair.py`
for the unit contract and `test_quarantine_acceptance.py` for the real
`blobservice` + held-GET + subprocess operator scenario) run with the same
`unittest` discovery. A full cross-process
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

The disaster-recovery acceptance simulation (paused `after_cut` cut, real
`blobservice` subprocess, independent worker processes for acknowledge /
`DeliveryPool` delivery / submit-and-deliver / collect, source library
removal, receipt-based restore, same-length corrupt receipt repair and retry,
and SIGKILL inside the export callback with same-path re-export) lives at the
same location:

```sh
python3 -I /workspace/selftest/run_acceptance.py     # prints ACCEPTANCE OK (checkpoint scenario)
```

The earlier end-to-end acceptance simulation for the baseline queue (real
`blobservice` subprocess, a pause-capable forwarding proxy, and independent
worker processes covering orphan reclamation, paused receipts, concurrent
acknowledge/collect and offline replay) lives outside the package at
`/workspace/selftest/` as well.
