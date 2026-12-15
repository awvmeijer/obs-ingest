"""Publish one year of pipeline output to a dataset repository on the Hugging Face Hub.

One commit per year. The commit adds every file the run produced for that year and deletes
files of that year that the run no longer has, so the published year always equals the last
run of that year. Other years are not touched, which lets many year jobs publish side by
side.

    obs-publish --output /mnt/out --year 2024 --run_id <run> --repo obs-ingest-global-hourly

The token is read from the HF_TOKEN environment variable. A new repository is created
private.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any

log = logging.getLogger("obs_ingest.publish")

SPLITS = ("train", "validation", "test")


def year_folders(year: int) -> list[str]:
    """Folders in the output that belong to one year and to nothing else."""
    return [
        f"analysis/year={year}",
        *(f"training/split={split}/year={year}" for split in SPLITS),
        f"crosscheck/year={year}",
        f"_runs/year={year}",
        f"_state/year={year}",
    ]


def local_files(root: Path, year: int, run_id: str) -> dict[str, Path]:
    """Path in the repository -> local file, for everything this year's run produced."""
    files: dict[str, Path] = {}
    for folder in year_folders(year)[:5]:
        for path in sorted((root / folder).rglob("*")):
            if path.is_file() and not path.name.endswith(".tmp"):
                files[path.relative_to(root).as_posix()] = path
    # Run records and inventory state are named by run on disk and by year in the repository,
    # so a rerun of a year replaces them.
    for path in sorted((root / "_runs" / run_id).glob("*")):
        if path.is_file():
            files[f"_runs/year={year}/{path.name}"] = path
    state = root / "_state" / "inventory.jsonl"
    if state.is_file():
        files[f"_state/year={year}/inventory.jsonl"] = state
    return files


def plan(local: dict[str, Path], remote: set[str]) -> tuple[list[str], list[str]]:
    """Paths to upload and paths to delete. Everything local is uploaded: the Hub skips
    files whose content it already has."""
    return sorted(local), sorted(remote - set(local))


def remote_files(api: Any, repo: str, year: int) -> set[str]:
    from huggingface_hub.errors import EntryNotFoundError
    from huggingface_hub.hf_api import RepoFile

    found: set[str] = set()
    for folder in year_folders(year):
        try:
            entries = list(api.list_repo_tree(repo, folder, recursive=True, repo_type="dataset"))
        except EntryNotFoundError:
            continue
        found.update(e.path for e in entries if isinstance(e, RepoFile))
    return found


def publish(root: Path, year: int, run_id: str, repo: str, attempts: int = 8) -> dict[str, int]:
    from huggingface_hub import CommitOperationAdd, CommitOperationDelete, HfApi
    from huggingface_hub.errors import HfHubHTTPError

    api = HfApi(token=os.environ["HF_TOKEN"])
    if "/" not in repo:
        repo = f"{api.whoami()['name']}/{repo}"
    api.create_repo(repo, repo_type="dataset", private=True, exist_ok=True)
    local = local_files(root, year, run_id)
    if not local:
        raise SystemExit(f"nothing to publish for {year} under {root}")

    for attempt in range(attempts):
        uploads, deletes = plan(local, remote_files(api, repo, year))
        operations: list[Any] = [
            CommitOperationAdd(path_in_repo=p, path_or_fileobj=str(local[p])) for p in uploads
        ]
        operations += [CommitOperationDelete(path_in_repo=p) for p in deletes]
        try:
            api.create_commit(
                repo,
                operations,
                commit_message=f"Year {year}, run {run_id}",
                repo_type="dataset",
            )
            break
        except HfHubHTTPError as exc:
            # Other year jobs commit to the same branch at the same time. A conflict or a
            # rate limit is expected now and then: wait and try again from a fresh listing.
            status = exc.response.status_code if exc.response is not None else 0
            if status not in (409, 412, 429) and status < 500:
                raise
            if attempt == attempts - 1:
                raise
            delay = min(300, 15 * 2**attempt)
            log.warning("commit failed with HTTP %s, retrying in %d s", status, delay)
            time.sleep(delay)

    size = sum(p.stat().st_size for p in local.values())
    return {"files_uploaded": len(uploads), "files_deleted": len(deletes), "bytes": size}


def publish_folder(root: Path, folder: str, repo: str, message: str) -> dict[str, int]:
    """Upload every file under root/folder in one commit, keeping paths. Nothing is deleted."""
    from huggingface_hub import CommitOperationAdd, HfApi

    api = HfApi(token=os.environ["HF_TOKEN"])
    if "/" not in repo:
        repo = f"{api.whoami()['name']}/{repo}"
    files = sorted(p for p in (root / folder).rglob("*") if p.is_file())
    files = [p for p in files if not p.name.endswith(".tmp")]
    if not files:
        return {"files_uploaded": 0, "files_deleted": 0, "bytes": 0}
    operations = [
        CommitOperationAdd(path_in_repo=p.relative_to(root).as_posix(), path_or_fileobj=str(p))
        for p in files
    ]
    api.create_commit(repo, operations, commit_message=message, repo_type="dataset")
    size = sum(p.stat().st_size for p in files)
    return {"files_uploaded": len(files), "files_deleted": 0, "bytes": size}


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--output", required=True)
    ap.add_argument("--year", type=int, default=None, help="Publish one year of the archive")
    ap.add_argument("--folder", default=None, help="Or: publish everything under this folder")
    ap.add_argument("--run_id", required=True)
    ap.add_argument("--repo", required=True, help="<dataset name> or <user>/<dataset name>")
    args = ap.parse_args(argv)
    started = time.monotonic()
    if (args.year is None) == (args.folder is None):
        ap.error("give exactly one of --year and --folder")
    if args.folder is not None:
        result = publish_folder(Path(args.output), args.folder, args.repo, f"Run {args.run_id}")
    else:
        result = publish(Path(args.output), args.year, args.run_id, args.repo)
    log.info(
        "published %d files (%.2f GB), deleted %d, in %.0f s",
        result["files_uploaded"],
        result["bytes"] / 1e9,
        result["files_deleted"],
        time.monotonic() - started,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
