"""Combine per-year run manifests into one summary.

Reads results/*/manifest.json (as committed on the run-results branch), keeps the most
recent successful run per year, and prints totals plus a per-decade table as Markdown.
Writes the same numbers as JSON when --json is given.

    git worktree add /tmp/results run-results
    python scripts/aggregate_runs.py /tmp/results/results --json docs/results.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

COUNTS = ("files_in", "bytes_in", "rows_in", "rows_out", "rows_extra_reports", "rows_summary",
          "rows_dead", "output_bytes", "partitions")  # fmt: skip


def load(results: Path) -> dict[int, dict[str, Any]]:
    by_year: dict[int, dict[str, Any]] = {}
    for path in sorted(results.glob("*/manifest.json")):
        manifest = json.loads(path.read_text())
        years = manifest["content"]["years"]
        if len(years) != 1:
            continue
        manifest["_dir"] = path.parent.name
        current = by_year.get(years[0])
        if current is None or manifest["run"]["started_at"] > current["run"]["started_at"]:
            by_year[years[0]] = manifest
    return by_year


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("results", type=Path)
    ap.add_argument("--json", type=Path, default=None)
    args = ap.parse_args()

    by_year = load(args.results)
    totals = {k: 0 for k in COUNTS}
    seconds = 0.0
    flags: dict[str, dict[str, int]] = {}
    decades: dict[int, dict[str, float]] = {}
    per_year: list[dict[str, Any]] = []
    for year, m in sorted(by_year.items()):
        t = m["content"]["totals"]
        part_seconds = sum(m["run"]["partition_seconds"].values())
        for k in COUNTS:
            totals[k] += t[k]
        seconds += part_seconds
        for variable, counts in m["content"]["flags"].items():
            agg = flags.setdefault(variable, {})
            for name, value in counts.items():
                agg[name] = agg.get(name, 0) + value
        d = decades.setdefault(year // 10 * 10, {k: 0 for k in (*COUNTS, "seconds")})
        for k in COUNTS:
            d[k] += t[k]
        d["seconds"] += part_seconds
        per_year.append(
            {
                "year": year,
                "run": m["_dir"],
                "partition_seconds": round(part_seconds, 1),
                **{k: t[k] for k in COUNTS},
            }  # fmt: skip
        )

    ok = totals["rows_in"] == (
        totals["rows_out"] + totals["rows_extra_reports"] + totals["rows_summary"]
        + totals["rows_dead"]
    )  # fmt: skip
    years = sorted(by_year)
    print(f"Years covered: {len(years)} ({years[0]} to {years[-1]})" if years else "No runs")
    missing = [y for y in range(years[0], years[-1] + 1) if y not in by_year] if years else []
    print(f"Years missing: {missing or 'none'}\n")
    print("| Measure | Value |\n| --- | --- |")
    print(f"| Files read | {totals['files_in']:,} |")
    print(f"| Bytes read | {totals['bytes_in'] / 1e9:,.1f} GB |")
    print(f"| Rows in | {totals['rows_in']:,} |")
    print(f"| Rows out | {totals['rows_out']:,} |")
    print(f"| Extra reports in the same hour | {totals['rows_extra_reports']:,} |")
    print(f"| Provider summary rows | {totals['rows_summary']:,} |")
    print(f"| Dead letters | {totals['rows_dead']:,} |")
    print(f"| Row accounting exact | {'yes' if ok else 'NO'} |")
    print(f"| Output | {totals['output_bytes'] / 1e9:,.2f} GB in {totals['partitions']:,} files |")
    print(f"| Partition time, summed | {seconds / 3600:,.2f} h |\n")
    print("| Decade | Files | GB in | Rows in | Rows out | Share kept | Dead letters |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for decade, d in sorted(decades.items()):
        share = d["rows_out"] / d["rows_in"] if d["rows_in"] else 0
        print(
            f"| {decade}s | {int(d['files_in']):,} | {d['bytes_in'] / 1e9:,.1f} "
            f"| {int(d['rows_in']):,} | {int(d['rows_out']):,} | {share:.0%} "
            f"| {int(d['rows_dead']):,} |"
        )
    print("\n| Variable | Present | Provider suspect | Out of range | Spike | Stuck | Malformed |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for name, c in sorted(flags.items()):
        print(
            f"| {name} | {c['present']:,} | {c['provider_suspect']:,} | {c['out_of_range']:,} "
            f"| {c['spike']:,} | {c['flatline']:,} | {c['malformed']:,} |"
        )
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(
            json.dumps(
                {
                    "totals": totals,
                    "accounting_exact": ok,
                    "partition_seconds": round(seconds, 1),
                    "flags": flags,
                    "years": per_year,
                    "missing_years": missing,
                },
                indent=1,
            )  # fmt: skip
        )


if __name__ == "__main__":
    main()
