"""Read one input file, pinned to the version the inventory saw."""

from __future__ import annotations

import hashlib
import urllib.parse
import urllib.request
from pathlib import Path

from obs_ingest.inventory import SourceFile, is_remote
from obs_ingest.retry import SourceChangedError, with_retries


def read_file(root: str, f: SourceFile) -> bytes:
    """Fetch the bytes of `f`. Raises SourceChangedError if it is no longer that version."""
    if not is_remote(root):
        data = (Path(root) / f.key).read_bytes()
        if hashlib.md5(data).hexdigest() != f.etag:  # noqa: S324 - a checksum, not security
            raise SourceChangedError(f.key)
        return data

    url = f"{root.rstrip('/')}/{urllib.parse.quote(f.key)}"
    request = urllib.request.Request(url, headers={"If-Match": f'"{f.etag}"'})

    def fetch() -> bytes:
        with urllib.request.urlopen(request, timeout=300) as resp:
            body: bytes = resp.read()
        if len(body) != f.size:
            raise ConnectionError(f"short read for {f.key}: {len(body)} of {f.size} bytes")
        return body

    return with_retries(fetch)
