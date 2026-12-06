# File-backed large-message queue

`Mailbox.submit` puts payload bytes in a dedicated local file and stores the file identity, size and checksum in a durable SQLite message reference. `next` resolves the oldest reference and checks the complete payload. Missing or altered payloads fail with the affected message number and leave the queue unchanged. `acknowledge` removes a reference, and `collect` removes unused finalized payload files, including files left by an interrupted metadata write. The producer, reader and collector serialize on the metadata database.

Use one database and its own protected blob directory on a POSIX filesystem supporting hard links. The caller coordinates ownership of the oldest message. This baseline has no leases, and acknowledgement is independent of downstream processing. Synchronization covers ordinary process failures. Directory-entry persistence across power loss and cleanup of interrupted staging files are outside the baseline.

## Run locally

Python 3.9+ with the standard library. The synthetic demo uses a 128 KiB body and deliberately alters its stored file.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
payload_bytes=131072 corrupt_read=rejected acknowledged_collected=1
```
