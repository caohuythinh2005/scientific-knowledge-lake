"""Summarize the committed OpenAlex fault-tolerance records as Markdown tables.

Each executor-loss run is paired with the baseline it names. The report shows, per trial, the
runtime cost of losing one executor during the timed join, how quickly Spark noticed the loss and
received a replacement executor, the repeated task, stage and shuffle work, and whether the
output matched the baseline exactly.

Usage: python3 experiments/fault_tolerance/summarize.py [--results DIR] [--output FILE]
"""

import argparse
import json
from pathlib import Path
from statistics import median
from typing import Any

HERE = Path(__file__).resolve().parent
Record = dict[str, Any]


def load(root: Path) -> list[Record]:
    """Read every run record below root, sorted by cohort size and run ID."""
    records = [json.loads(path.read_text(encoding="utf-8")) for path in root.glob("*/*.json")]
    return sorted(
        records,
        key=lambda r: (r["metadata"].get("compressed_bytes") or 0, r["cohort"], r["run_id"]),
    )


def pairs(records: list[Record]) -> list[tuple[Record, Record]]:
    """Pair each executor-loss run with its baseline; unpaired runs are skipped."""
    baselines = {r["run_id"]: r for r in records if r["role"] == "baseline"}
    return [
        (baselines[r["metadata"]["baseline_id"]], r)
        for r in records
        if r["role"] == "executor_loss" and r["metadata"].get("baseline_id") in baselines
    ]


def _gb(value: float | None) -> str:
    return "—" if value is None else f"{value / 1e9:.2f}"


def _seconds(value_ms: float | None) -> str:
    return "—" if value_ms is None else f"{value_ms / 1000:.1f}"


def _row(cells: list[str]) -> str:
    return "| " + " | ".join(cells) + " |"


def trial_table(matched: list[tuple[Record, Record]]) -> list[str]:
    """One row per (baseline, executor-loss) pair."""
    header = [
        "Cohort",
        "Input (GB)",
        "Executors",
        "Baseline (s)",
        "With loss (s)",
        "Overhead",
        "Killed in stage",
        "Detected (s)",
        "Replacement (s)",
        "Failed tasks",
        "Retried tasks",
        "Resubmitted stages",
        "Extra shuffle read (GB)",
        "Output match",
        "Loss run",
    ]
    lines = [_row(header), _row(["---"] * len(header))]
    for base, loss in matched:
        before = base["result"]["runtime_seconds"]
        after = loss["result"]["runtime_seconds"]
        fault = loss.get("fault", {})
        work, base_work = loss["benchmark_work"], base["benchmark_work"]
        extra = work["shuffle_read_bytes"] - base_work["shuffle_read_bytes"]
        lines.append(
            _row(
                [
                    loss["cohort"],
                    _gb(loss["metadata"].get("compressed_bytes")),
                    str(loss["resources"].get("executors") or "—"),
                    f"{before:.1f}",
                    f"{after:.1f}",
                    f"{after - before:+.1f} s ({(after - before) / before:+.0%})",
                    str(fault.get("stage", "—")),
                    _seconds(fault.get("detection_ms")),
                    _seconds(fault.get("replacement_registered_ms")),
                    str(work["failed_task_attempts"]),
                    str(work["retried_task_attempts"]),
                    str(work["resubmitted_stage_attempts"]),
                    _gb(extra),
                    "yes" if loss["result"].get("baseline_match") else "**no**",
                    f"`{loss['run_id']}`",
                ]
            )
        )
    return lines


def cohort_table(matched: list[tuple[Record, Record]]) -> list[str]:
    """Median overhead and recovery per cohort, with the share of exact outputs."""
    header = [
        "Cohort",
        "Trials",
        "Median baseline (s)",
        "Median overhead",
        "Median detection (s)",
        "Median replacement (s)",
        "Exact output",
    ]
    lines = [_row(header), _row(["---"] * len(header))]
    cohorts: dict[str, list[tuple[Record, Record]]] = {}
    for base, loss in matched:
        cohorts.setdefault(loss["cohort"], []).append((base, loss))
    for cohort, items in cohorts.items():
        before = [b["result"]["runtime_seconds"] for b, _ in items]
        ratios = [
            (lo["result"]["runtime_seconds"] - b["result"]["runtime_seconds"])
            / b["result"]["runtime_seconds"]
            for b, lo in items
        ]
        detection = [
            lo["fault"]["detection_ms"]
            for _, lo in items
            if lo.get("fault", {}).get("detection_ms") is not None
        ]
        replacement = [
            lo["fault"]["replacement_registered_ms"]
            for _, lo in items
            if lo.get("fault", {}).get("replacement_registered_ms") is not None
        ]
        exact = sum(bool(lo["result"].get("baseline_match")) for _, lo in items)
        lines.append(
            _row(
                [
                    cohort,
                    str(len(items)),
                    f"{median(before):.1f}",
                    f"{median(ratios):+.0%}",
                    _seconds(median(detection)) if detection else "—",
                    _seconds(median(replacement)) if replacement else "—",
                    f"{exact}/{len(items)}",
                ]
            )
        )
    return lines


def render(records: list[Record]) -> str:
    """Build the Markdown report."""
    matched = pairs(records)
    lines = [
        "# OpenAlex executor-loss experiments",
        "",
        "Generated by `experiments/fault_tolerance/summarize.py` from "
        "`experiments/fault_tolerance/results/openalex/`. Each trial runs the institution join "
        "(works ⋈ work_authorships ⋈ institutions, sort-merge) twice on the same pinned Silver "
        "snapshots and Spark resources. The executor-loss run deletes one executor pod, without "
        "a grace period, while a timed shuffle stage is reading, and must reproduce the baseline "
        "output rows, joined rows and checksum.",
        "",
        "## Per cohort",
        "",
        *cohort_table(matched),
        "",
        "## Per trial",
        "",
        *trial_table(matched),
        "",
        "Overhead is the timed join runtime with the loss minus the paired baseline. Detected is "
        "the delay from the pod deletion request to the driver's executor-removed event; "
        "replacement is the delay to the next executor registration. Failed and retried tasks, "
        "resubmitted stages and extra shuffle read count the work Spark repeated in the timed "
        "query (shuffle files on the lost executor must be recomputed by their map stage).",
    ]
    unpaired = {r["run_id"] for r in records} - {r["run_id"] for pair in matched for r in pair}
    if unpaired:
        lines += ["", "Unpaired runs (not in the tables): " + ", ".join(sorted(unpaired)) + "."]
    return "\n".join(lines) + "\n"


def main() -> None:
    """Write the report next to the records."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results" / "openalex")
    parser.add_argument("--output", type=Path, default=HERE / "results" / "openalex-summary.md")
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(render(load(args.results)), encoding="utf-8")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
