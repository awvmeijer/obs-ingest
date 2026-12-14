"""Print a short Markdown summary of a run manifest."""

from __future__ import annotations

import json
import sys


def main(path: str) -> None:
    with open(path, encoding="utf-8") as fh:
        manifest = json.load(fh)
    content, run = manifest["content"], manifest["run"]
    t = content["totals"]
    seconds = sum(run["partition_seconds"].values())
    print(f"### Run {run['run_id']} (years {content['years']})\n")
    print("| Measure | Value |")
    print("| --- | --- |")
    print(f"| Files read | {t['files_in']:,} |")
    print(f"| Bytes read | {t['bytes_in'] / 1e9:.2f} GB |")
    print(f"| Rows in | {t['rows_in']:,} |")
    print(f"| Rows out (one per station and hour) | {t['rows_out']:,} |")
    print(f"| Extra reports in the same hour | {t['rows_extra_reports']:,} |")
    print(f"| Provider summary rows | {t['rows_summary']:,} |")
    print(f"| Dead letters | {t['rows_dead']:,} |")
    print(f"| Output | {t['output_bytes'] / 1e9:.3f} GB in {t['partitions']} partitions |")
    print(f"| Partition time, summed | {seconds:,.0f} s |")
    print(f"| Code commit | `{content['code_commit'][:12]}` |")
    print(f"| Content checksum | `{run['content_sha256'][:16]}` |")
    training = content.get("training")
    if training:
        n = training["samples"]
        print(
            f"| Training samples ({training['window_hours']} h) | {training['windows_kept']:,} of "
            f"{training['windows_possible']:,} possible; train {n['train']:,}, "
            f"validation {n['validation']:,}, test {n['test']:,} |"
        )
        print(f"| Training output | {training['output_bytes'] / 1e9:.3f} GB |")
    print()
    print("| Variable | Present | Provider suspect | Out of range | Spike | Flatline | Malformed |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for name, c in content["flags"].items():
        print(
            f"| {name} | {c['present']:,} | {c['provider_suspect']:,} | {c['out_of_range']:,} "
            f"| {c['spike']:,} | {c['flatline']:,} | {c['malformed']:,} |"
        )


if __name__ == "__main__":
    main(sys.argv[1])
