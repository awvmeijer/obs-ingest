"""Reading the training layer back as batches."""

from pathlib import Path

import numpy as np
import pytest

from obs_ingest.loader import iter_batches, list_files, load_normalisation
from obs_ingest.pipeline import main


@pytest.fixture
def output(source_dir: Path, tmp_path: Path) -> Path:
    out = tmp_path / "out"
    args = [f"--source={source_dir}", "--years=2024", f"--output={out}", "--buckets=2"]
    assert main([*args, "--run_id=r1", "--window_hours=24"]) == 0
    return out


def test_batches_have_fixed_shape_and_are_normalised(output: Path) -> None:
    norm = load_normalisation(output / "_runs" / "r1" / "manifest.json")
    batches = list(iter_batches(output, "train", batch_size=4, normalisation=norm))
    assert sum(b["x"].shape[0] for b in batches) == 14
    for b in batches:
        assert b["x"].shape[1:] == (24, 6) and b["x"].dtype == np.float32
        assert b["mask"].shape == b["x"].shape and np.isfinite(b["x"]).all()
        assert (b["x"][~b["mask"]] == 0).all()
        assert b["position"].shape == (b["x"].shape[0], 3)
    # Normalised with train statistics, so observed train values have mean 0 and std 1.
    temp = np.concatenate([b["x"][..., 0][b["mask"][..., 0]] for b in batches])
    assert temp.mean() == pytest.approx(0.0, abs=1e-4)
    assert temp.std() == pytest.approx(1.0, abs=1e-4)


def test_shards_cover_the_split_once_and_seed_changes_only_the_order(output: Path) -> None:
    whole = [
        s
        for b in iter_batches(output, "train")
        for s in zip(b["station_id"], b["start_time"], strict=True)
    ]
    parts = [
        s
        for i in range(2)
        for b in iter_batches(output, "train", shard=(i, 2))
        for s in zip(b["station_id"], b["start_time"], strict=True)
    ]
    shuffled = [
        s
        for b in iter_batches(output, "train", seed=3)
        for s in zip(b["station_id"], b["start_time"], strict=True)
    ]
    assert len(list_files(output, "train")) == 2
    assert sorted(whole) == sorted(parts) == sorted(shuffled)
    assert len(set(whole)) == len(whole)
