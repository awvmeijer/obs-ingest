"""Planning of what to upload and delete when a year is published."""

from pathlib import Path

from obs_ingest.publish import local_files, plan, year_folders


def _touch(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x")


def test_local_files_cover_one_year_and_rename_run_records(tmp_path: Path) -> None:
    _touch(tmp_path / "analysis/year=2024/bucket=000.parquet")
    _touch(tmp_path / "analysis/year=2024/bucket=001.parquet.tmp")
    _touch(tmp_path / "analysis/year=2023/bucket=000.parquet")
    _touch(tmp_path / "training/split=train/year=2024/bucket=000.parquet")
    _touch(tmp_path / "crosscheck/year=2024/summary.json")
    _touch(tmp_path / "_runs/r7/manifest.json")
    _touch(tmp_path / "_runs/other/manifest.json")
    _touch(tmp_path / "_state/inventory.jsonl")
    assert sorted(local_files(tmp_path, 2024, "r7")) == [
        "_runs/year=2024/manifest.json",
        "_state/year=2024/inventory.jsonl",
        "analysis/year=2024/bucket=000.parquet",
        "crosscheck/year=2024/summary.json",
        "training/split=train/year=2024/bucket=000.parquet",
    ]


def test_plan_deletes_only_what_the_run_no_longer_has() -> None:
    local = {"analysis/year=2024/bucket=000.parquet": Path("a")}
    remote = {"analysis/year=2024/bucket=000.parquet", "analysis/year=2024/bucket=009.parquet"}
    assert plan(local, remote) == (
        ["analysis/year=2024/bucket=000.parquet"],
        ["analysis/year=2024/bucket=009.parquet"],
    )


def test_year_folders_never_overlap_between_years() -> None:
    a, b = year_folders(2023), year_folders(2024)
    assert not set(a) & set(b)
    assert all(not x.startswith(y + "/") for x in a for y in b)
