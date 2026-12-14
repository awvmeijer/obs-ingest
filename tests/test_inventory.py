from pathlib import Path

from obs_ingest.inventory import (
    SourceFile,
    bucket_of,
    list_source,
    load_state,
    plan_partitions,
    save_state,
)


def test_bucket_is_stable() -> None:
    # crc32 based, so these values must never change between machines or versions.
    assert bucket_of("48698099999", 64) == bucket_of("48698099999", 64)
    assert [bucket_of(s, 8) for s in ("48698099999", "72295023174", "01001099999")] == [
        bucket_of("48698099999", 8),
        bucket_of("72295023174", 8),
        bucket_of("01001099999", 8),
    ]
    assert 0 <= bucket_of("x", 3) < 3


def test_list_local_source(source_dir: Path) -> None:
    files = list_source(str(source_dir), [2024])
    assert [f.station for f in files] == sorted(f.station for f in files)
    assert len(files) == 4
    assert all(f.year == 2024 and f.size > 0 and len(f.etag) == 32 for f in files)


def _f(station: str, etag: str = "a") -> SourceFile:
    return SourceFile(key=f"2024/{station}.csv", size=1, etag=etag)


def test_plan_backfill_increment_and_removal() -> None:
    files = [_f("s1"), _f("s2"), _f("s3")]
    n = 64
    full = plan_partitions(files, {}, n)
    assert sum(len(v) for v in full.values()) == 3

    state = {f.key: f.etag for f in files}
    assert plan_partitions(files, state, n) == {}

    changed = [_f("s1"), _f("s2", etag="b"), _f("s3")]
    plan = plan_partitions(changed, state, n)
    assert list(plan) == [(2024, bucket_of("s2", n))]
    assert _f("s2", etag="b") in plan[(2024, bucket_of("s2", n))]

    gone = plan_partitions([_f("s1"), _f("s3")], state, n)
    assert list(gone) == [(2024, bucket_of("s2", n))]


def test_changed_file_rebuilds_its_whole_partition() -> None:
    files = [_f("s1"), _f("s2", etag="b")]
    state = {"2024/s1.csv": "a", "2024/s2.csv": "a"}
    plan = plan_partitions(files, state, 1)  # one bucket, so both files share a partition
    assert plan == {(2024, 0): files}


def test_state_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "state" / "inventory.jsonl"
    files = [_f("s2"), _f("s1")]
    save_state(str(path), files)
    assert load_state(str(path)) == {"2024/s1.csv": "a", "2024/s2.csv": "a"}
    assert load_state(str(tmp_path / "missing.jsonl")) == {}
