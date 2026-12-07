"""Independent HTTP payload service for the blob queue.

``python3 -m blobservice DIR PORT`` serves finalized ``<32-hex>.blob``
payloads over loopback HTTP.  See :mod:`blobservice.server` for details.
"""
from .server import (
    BLOB_KEY_RE,
    MAX_BLOBS,
    MAX_BODY,
    BlobServiceHandler,
    BlobServiceServer,
    build_server,
    main,
    serve,
)

__all__ = [
    "BLOB_KEY_RE",
    "MAX_BLOBS",
    "MAX_BODY",
    "BlobServiceHandler",
    "BlobServiceServer",
    "build_server",
    "main",
    "serve",
]
