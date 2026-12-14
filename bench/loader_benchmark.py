"""Time how fast the training layer can be read as batches.

    python bench/loader_benchmark.py /path/to/output --manifest /path/to/manifest.json

Reads every sample of the split once and prints a small JSON report. With --readers N it
also runs N reader processes side by side, each on its own share of the files.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from obs_ingest.loader import iter_batches, list_files, load_normalisation


def read_all(
    root: str, split: str, batch_size: int, manifest: str | None, shard: tuple[int, int]
) -> dict[str, float]:
    norm = load_normalisation(manifest) if manifest else None
    samples = values = observed = batches = 0
    checksum = 0.0
    started = time.perf_counter()
    for batch in iter_batches(root, split, batch_size, norm, shard=shard):
        x = batch["x"]
        samples += x.shape[0]
        values += x.size
        observed += int(batch["mask"].sum())
        checksum += float(x.sum(dtype="float64"))
        batches += 1
    return {
        "samples": samples,
        "batches": batches,
        "values": values,
        "observed": observed,
        "checksum": checksum,
        "seconds": time.perf_counter() - started,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--split", default="train")
    ap.add_argument("--batch_size", type=int, default=256)
    ap.add_argument("--manifest", default=None, help="Run manifest with normalisation statistics")
    ap.add_argument("--readers", type=int, default=os.cpu_count() or 1)
    args = ap.parse_args()

    files = list_files(args.root, args.split)
    size = sum(f.stat().st_size for f in files)
    report: dict[str, Any] = {
        "split": args.split,
        "files": len(files),
        "bytes_on_disk": size,
        "batch_size": args.batch_size,
        "cpu_count": os.cpu_count(),
    }

    one = read_all(args.root, args.split, args.batch_size, args.manifest, (0, 1))
    report["one_reader"] = {
        **one,
        "samples_per_second": one["samples"] / one["seconds"],
        "decoded_mb_per_second": one["values"] * 4 / 1e6 / one["seconds"],
    }

    if args.readers > 1:
        started = time.perf_counter()
        with ProcessPoolExecutor(max_workers=args.readers) as pool:
            jobs = [
                pool.submit(
                    read_all,
                    args.root,
                    args.split,
                    args.batch_size,
                    args.manifest,
                    (i, args.readers),
                )
                for i in range(args.readers)
            ]
            parts = [j.result() for j in jobs]
        seconds = time.perf_counter() - started
        samples = sum(int(p["samples"]) for p in parts)
        if samples != one["samples"]:
            raise SystemExit(f"readers saw {samples} samples, one reader saw {one['samples']}")
        report["many_readers"] = {
            "readers": args.readers,
            "samples": samples,
            "seconds": seconds,
            "samples_per_second": samples / seconds,
        }

    print(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
