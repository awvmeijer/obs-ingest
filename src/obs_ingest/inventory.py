"""Inventory: what files exist at the source, and which changed since the last run.

The inventory is taken once, when a run starts. It pins the checksum (ETag) of every input
file. Workers then ask the source for exactly that version, so a file that is rewritten
while the run is in flight makes its partition fail loudly instead of mixing versions.

The same listing drives all three modes of operation:

- backfill: no previous state, every file is new
- daily increment: only partitions with a new or changed file are rebuilt
- rerun: delete the state file (or pass --force) to rebuild everything
"""

from __future__ import annotations

import hashlib
import json
import re
import urllib.parse
import urllib.request
import zlib
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path

from obs_ingest.retry import with_retries


@dataclass(frozen=True, order=True)
class SourceFile:
    key: str  # path below the source root, for example "2024/48698099999.csv"
    size: int
    etag: str

    @property
    def year(self) -> int:
        return int(self.key.split("/", 1)[0])

    @property
    def station(self) -> str:
        return Path(self.key).stem


def bucket_of(station: str, n_buckets: int) -> int:
    """Stable partition for a station. crc32 is the same on every machine and Python."""
    return zlib.crc32(station.encode("utf-8")) % n_buckets


def is_remote(root: str) -> bool:
    return root.startswith(("http://", "https://"))


_CONTENTS = re.compile(
    r"<Contents>.*?<Key>([^<]+)</Key>.*?<ETag>([^<]+)</ETag>.*?<Size>(\d+)</Size>.*?</Contents>",
    re.S,
)
_TOKEN = re.compile(r"<NextContinuationToken>([^<]+)</NextContinuationToken>")


def _list_s3(root: str, prefix: str) -> Iterator[SourceFile]:
    """List a public S3 bucket over plain HTTPS. No credentials and no SDK needed."""
    token: str | None = None
    while True:
        url = f"{root.rstrip('/')}/?list-type=2&prefix={urllib.parse.quote(prefix)}"
        if token:
            url += "&continuation-token=" + urllib.parse.quote(token, safe="")

        def fetch(u: str = url) -> str:
            with urllib.request.urlopen(u, timeout=60) as resp:
                return str(resp.read().decode("utf-8"))

        page = with_retries(fetch)
        for key, etag, size in _CONTENTS.findall(page):
            if key.endswith(".csv"):
                yield SourceFile(
                    key=key, size=int(size), etag=etag.replace("&quot;", "").strip('"')
                )
        match = _TOKEN.search(page)
        if not match:
            return
        token = match.group(1)


def _list_local(root: str, prefix: str) -> Iterator[SourceFile]:
    base = Path(root)
    for path in sorted((base / prefix).glob("*.csv")):
        data = path.read_bytes()
        yield SourceFile(
            key=path.relative_to(base).as_posix(),
            size=len(data),
            etag=hashlib.md5(data).hexdigest(),  # noqa: S324 - a checksum, not security
        )


def list_source(root: str, years: Iterable[int]) -> list[SourceFile]:
    """List every input file for the given years, sorted by key."""
    lister = _list_s3 if is_remote(root) else _list_local
    files: list[SourceFile] = []
    for year in years:
        files.extend(lister(root, f"{year}/"))
    return sorted(files)


def load_state(path: str | None) -> dict[str, str]:
    """Read the previous inventory: key -> etag. Empty when there is none."""
    if not path or not Path(path).exists():
        return {}
    state: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            row = json.loads(line)
            state[row["key"]] = row["etag"]
    return state


def save_state(path: str, files: Iterable[SourceFile]) -> None:
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        for f in sorted(files):
            fh.write(json.dumps(asdict(f), sort_keys=True) + "\n")
    tmp.replace(out)


Partition = tuple[int, int]  # (year, bucket)


def plan_partitions(
    files: list[SourceFile], previous: dict[str, str], n_buckets: int
) -> dict[Partition, list[SourceFile]]:
    """Group files into partitions and keep only partitions that need a rebuild.

    A partition is rebuilt as a whole when any of its files is new, changed or gone.
    That keeps every output file a pure function of its current input files.
    """
    current = {f.key: f.etag for f in files}
    dirty: set[Partition] = set()
    for f in files:
        if previous.get(f.key) != f.etag:
            dirty.add((f.year, bucket_of(f.station, n_buckets)))
    for key in previous.keys() - current.keys():
        year = int(key.split("/", 1)[0])
        dirty.add((year, bucket_of(Path(key).stem, n_buckets)))

    plan: dict[Partition, list[SourceFile]] = {p: [] for p in dirty}
    for f in files:
        part = (f.year, bucket_of(f.station, n_buckets))
        if part in plan:
            plan[part].append(f)
    return plan
