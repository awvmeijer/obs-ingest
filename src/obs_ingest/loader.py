"""Read the training layer as fixed-shape batches.

A batch is plain numpy: `x` has shape (batch, hours, variables) and is normalised with the
statistics from the run manifest, `mask` has the same shape and is True where a value was
observed. Missing values are 0 in `x` after normalisation, so a model must use the mask.
The arrays are C-contiguous float32, which `torch.from_numpy` can wrap without a copy.

Files are visited in a fixed order, or in an order shuffled by a seed. Row order inside a
file is kept, so shuffle further in the training code if single stations must not dominate
a batch.
"""

from __future__ import annotations

import json
import random
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from obs_ingest.transforms.window import TRAIN_VARIABLES


def list_files(root: str | Path, split: str) -> list[Path]:
    return sorted((Path(root) / "training" / f"split={split}").rglob("*.parquet"))


def load_normalisation(manifest_path: str | Path) -> dict[str, tuple[float, float]]:
    """Mean and standard deviation per variable, as written by the pipeline run."""
    content = json.loads(Path(manifest_path).read_text())["content"]
    stats = content["training"]["normalisation"]
    return {v: (float(s["mean"]), float(s["std"])) for v, s in stats.items()}


def _block(batch: pa.RecordBatch, variable: str) -> np.ndarray:
    column = batch.column(variable)
    hours = column.type.list_size
    flat = column.flatten().to_numpy(zero_copy_only=False)
    return flat.reshape(len(column), hours)


def iter_batches(
    root: str | Path,
    split: str,
    batch_size: int = 256,
    normalisation: dict[str, tuple[float, float]] | None = None,
    variables: tuple[str, ...] = TRAIN_VARIABLES,
    seed: int | None = None,
    shard: tuple[int, int] = (0, 1),
) -> Iterator[dict[str, Any]]:
    """Yield batches from one split.

    `shard=(i, n)` reads every n-th file starting at file i, so n readers can share a split
    without overlap.
    """
    files = list_files(root, split)
    if seed is not None:
        random.Random(seed).shuffle(files)
    files = files[shard[0] :: shard[1]]
    columns = ["station_id", "start_time", "latitude", "longitude", "elevation_m", *variables]
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=batch_size, columns=columns):
            x = np.stack([_block(batch, v) for v in variables], axis=2)
            mask = np.isfinite(x)
            if normalisation:
                mean = np.array([normalisation[v][0] for v in variables], dtype="float32")
                std = np.array([normalisation[v][1] or 1.0 for v in variables], dtype="float32")
                x = (x - mean) / std
            x = np.where(mask, x, np.float32(0.0)).astype("float32", copy=False)
            yield {
                "x": np.ascontiguousarray(x),
                "mask": mask,
                "station_id": batch.column("station_id").to_pylist(),
                "start_time": batch.column("start_time").to_numpy(zero_copy_only=False),
                "position": np.stack(
                    [
                        batch.column(c).to_numpy(zero_copy_only=False)
                        for c in ("latitude", "longitude", "elevation_m")
                    ],
                    axis=1,
                ),
            }
