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
        check = path.parent / "crosscheck_summary.json"
        manifest["_crosscheck"] = json.loads(check.read_text()) if check.exists() else None
        current = by_year.get(years[0])
        if current is None or manifest["run"]["started_at"] > current["run"]["started_at"]:
            by_year[years[0]] = manifest
    return by_year


def combine_training(by_year: dict[int, dict[str, Any]]) -> dict[str, Any] | None:
    """Add up the training layer over years. Normalisation uses the train split only."""
    parts = [m["content"].get("training") for m in by_year.values()]
    parts = [t for t in parts if t]
    if not parts:
        return None
    moments: dict[str, list[float]] = {}
    for t in parts:
        for name, (count, total, squares) in t["moments"].items():
            m = moments.setdefault(name, [0, 0.0, 0.0])
            m[0] += count
            m[1] += total
            m[2] += squares
    stats = {}
    for name, (count, total, squares) in moments.items():
        mean = total / count if count else float("nan")
        var = max(squares / count - mean * mean, 0.0) if count else float("nan")
        stats[name] = {"count": int(count), "mean": mean, "std": var**0.5}
    return {
        "years": len(parts),
        "window_hours": parts[0]["window_hours"],
        "windows_possible": sum(t["windows_possible"] for t in parts),
        "windows_kept": sum(t["windows_kept"] for t in parts),
        "samples": {s: sum(t["samples"][s] for t in parts) for s in parts[0]["samples"]},
        "output_bytes": sum(t["output_bytes"] for t in parts),
        "coverage": {
            label: sum(t.get("coverage", {}).get(label, 0) for t in parts)
            for label in parts[-1].get("coverage", {})
        },
        "normalisation": stats,
    }


def combine_crosscheck(by_year: dict[int, dict[str, Any]]) -> dict[str, Any] | None:
    """Day-weighted agreement with GHCN-Daily, per decade and overall."""

    def empty(label: str) -> dict[str, Any]:
        blank = {"days": 0, "sum": 0.0, "within_days": 0.0}
        return {"label": label, "stations_max": 0, "TMAX": dict(blank), "TMIN": dict(blank)}

    groups: dict[str, dict[str, Any]] = {}
    for year, m in sorted(by_year.items()):
        check = m.get("_crosscheck")
        if not check:
            continue
        for label in (f"{year // 10 * 10}s", "All years"):
            g = groups.setdefault(label, empty(label))
            g["stations_max"] = max(g["stations_max"], check["stations_compared"])
            for name in ("TMAX", "TMIN"):
                e = check["elements"][name]
                days = e["days_compared"]
                if days:
                    g[name]["days"] += days
                    g[name]["sum"] += e["mean_difference_c"] * days
                    g[name]["within_days"] += e["share_within_1c"] * days
    if not groups:
        return None
    for g in groups.values():
        for name in ("TMAX", "TMIN"):
            e = g[name]
            days = e["days"]
            g[name] = {
                "days": days,
                "mean": e["sum"] / days if days else float("nan"),
                "within": e["within_days"] / days if days else float("nan"),
            }
    overall = groups.pop("All years")
    return {"decades": list(groups.values()), "all": overall}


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

    training = combine_training(by_year)
    crosscheck = combine_crosscheck(by_year)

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
    if training:
        n = training["samples"]
        print("\n| Training layer | Value |\n| --- | --- |")
        print(f"| Years with samples | {training['years']} |")
        print(
            f"| Samples kept | {training['windows_kept']:,} of {training['windows_possible']:,} |"
        )
        print(f"| Train, validation, test | {n['train']:,}, {n['validation']:,}, {n['test']:,} |")
        print(f"| Size | {training['output_bytes'] / 1e9:,.2f} GB |")
        covered = sum(training["coverage"].values())
        if covered:
            print("\n| Hours with a usable temperature | Possible samples | Share |")
            print("| --- | --- | --- |")
            for label, count in training["coverage"].items():
                name = "none" if label == "0" else f"{label}%"
                print(f"| {name} | {count:,} | {count / covered:.1%} |")
    if crosscheck:
        print("\n| Decade | Stations | Days compared | Max: mean diff | Max: within 1 C "
              "| Min: mean diff | Min: within 1 C |")  # fmt: skip
        print("| --- | --- | --- | --- | --- | --- | --- |")
        for row in [*crosscheck["decades"], crosscheck["all"]]:
            if not row["TMAX"]["days"]:
                continue
            print(
                f"| {row['label']} | {row['stations_max']:,} | {row['TMAX']['days']:,} "
                f"| {row['TMAX']['mean']:+.2f} | {row['TMAX']['within']:.0%} "
                f"| {row['TMIN']['mean']:+.2f} | {row['TMIN']['within']:.0%} |"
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
                    "training": training,
                    "crosscheck": crosscheck,
                },
                indent=1,
            )  # fmt: skip
        )


if __name__ == "__main__":
    main()
