"""Convert completed benchmark runs into a reproducible comparison and chart."""

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median
from typing import Any

import matplotlib

from skl.config import Settings, get_settings
from skl.ingestion.openalex_downloader import json_bytes
from skl.utils.artifacts import Artifacts

matplotlib.use("Agg")
from matplotlib import pyplot as plt  # noqa: E402


def read_run(settings: Settings, run_id: str) -> dict[str, Any]:
    """Read one run and aggregate only the Spark stages belonging to its benchmark."""
    evidence = Artifacts(settings, run_id)
    metadata = evidence.read_json("metadata.json")
    result = evidence.read_json("result.json")
    telemetry = evidence.read_json("metrics.json")
    spark = evidence.read_json("spark.json")
    stages = [row for row in telemetry["stages"] if "benchmark" in row["groups"]]
    peaks = telemetry["executor_peak_metrics"]
    executor_ids = [key for key in peaks if key != "driver"]
    num_executors = int(spark["configuration"]["spark.executor.instances"] or 1)
    cores = int(spark["configuration"]["spark.executor.cores"] or 1)
    row = {
        "run_id": run_id,
        **metadata,
        **result,
        "executors": num_executors,
        "registered_executors": len({row["executor_id"] for row in telemetry["added_executors"]}),
        "executor_cores": cores,
        "executor_heap": spark["configuration"]["spark.executor.memory"],
        "executor_overhead": spark["configuration"]["spark.executor.memoryOverhead"],
        "executor_jvm_heap_peak_bytes": max(
            (peaks[key].get("JVMHeapMemory", 0) for key in executor_ids),
            default=None,
        ),
        "peak_task_execution_memory_bytes": max(
            (stage["peak_task_execution_memory_bytes"] for stage in stages),
            default=None,
        ),
        "max_straggler_ratio": max(
            (
                stage["straggler_ratio_max_over_median"]
                for stage in stages
                if stage["straggler_ratio_max_over_median"] is not None
            ),
            default=None,
        ),
        "executor_cpu_core_utilization": sum(stage["executor_cpu_ns"] for stage in stages)
        / (result["runtime_seconds"] * num_executors * cores * 1e9),
        **{
            field: sum(stage[field] for stage in stages)
            for field in (
                "shuffle_read_bytes",
                "shuffle_write_bytes",
                "input_rows",
                "input_bytes",
                "memory_spill_bytes",
                "disk_spill_bytes",
                "failed_task_attempts",
                "retried_task_attempts",
            )
        },
    }
    row["task_input_mbps"] = row["input_bytes"] / result["runtime_seconds"] / 1_000_000
    if metadata["suite"] == "partitioning":
        row.update(evidence.read_json("layout_files.json"))
        if metadata.get("trino_repetitions", 0):
            queries = evidence.read_json("trino.json")
            row["trino_median_runtime_seconds"] = median(q["runtime_seconds"] for q in queries)
    return row


def compare(rows: list[dict[str, Any]]) -> None:
    """Verify like-for-like output and derive strong scaling from the fewest executors."""
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[
            row["suite"],
            row["dataset_id"],
            tuple(sorted(row["snapshot_ids"].items())),
            row["year"] if row["suite"] == "partitioning" else None,
            row["partitions"],
            row.get("warmup_runs", 0),
            row.get("peer_sample"),
            row["executor_cores"],
            row["executor_heap"],
            row["executor_overhead"],
        ].append(row)
    for runs in groups.values():
        identities = {(run["output_rows"], run["joined_rows"], run["checksum"]) for run in runs}
        if len(identities) != 1:
            raise ValueError(f"Mismatched benchmark output: {[run['run_id'] for run in runs]}")
        if runs[0]["suite"] != "scale_out":
            continue
        tests: dict[int, list[float]] = defaultdict(list)
        for run in runs:
            tests[run["executors"]].append(run["runtime_seconds"])
        baseline_workers = min(tests)
        baseline_runtime = median(tests[baseline_workers])
        for run in runs:
            runtime = median(tests[run["executors"]])
            run["strong_speedup"] = baseline_runtime / runtime
            run["strong_efficiency"] = run["strong_speedup"] * baseline_workers / run["executors"]


def plot(rows: list[dict[str, Any]], output: Path) -> None:
    """Show median runtimes by experiment setting and executor count."""
    cases: dict[tuple[str, str, str, int], list[float]] = defaultdict(list)
    for row in rows:
        key = (
            row["suite"],
            row["variant"],
            f"{row['compressed_bytes'] / 1e9:.1f} GB",
            row["executors"],
        )
        cases[key].append(row["runtime_seconds"])
    labels = [f"{s} / {v} · {size} · {cpu} exec." for s, v, size, cpu in cases]
    figure, axis = plt.subplots(figsize=(10, max(2.5, len(cases) * 0.45)))
    axis.barh(labels, [median(runtimes) for runtimes in cases.values()], color="#267b86")
    axis.invert_yaxis()
    axis.set_xlabel("Median benchmark runtime (seconds)")
    axis.grid(axis="x", color="#dddddd", linewidth=0.6)
    axis.set_axisbelow(True)
    figure.tight_layout()
    figure.savefig(output, dpi=160)
    plt.close(figure)


def main() -> None:
    """Summarize local or S3 evidence without reading input data."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("run_ids", nargs="+")
    args = parser.parse_args()
    settings = get_settings()
    rows = []
    for run_id in args.run_ids:
        result = Artifacts(settings, run_id).read_json("result.json")
        if result.get("status") == "failed":
            # A broadcast that outgrew memory: there is no timed run to compare.
            print(f"WARNING: {run_id} failed as recorded ({result['error']}); left out")
            continue
        rows.append(read_run(settings, run_id))
    if not rows:
        raise SystemExit("No completed runs to summarize")
    for row in rows:
        if row["registered_executors"] < row["executors"]:
            print(
                f"WARNING: {row['run_id']} ran on {row['registered_executors']} of "
                f"{row['executors']} executors; exclude it from comparisons"
            )
    compare(rows)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "results.json").write_bytes(json_bytes(rows))
    with (args.output / "results.csv").open("w", newline="") as handle:
        columns = sorted(set().union(*(row.keys() for row in rows)))
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    plot(rows, args.output / "runtime.png")


if __name__ == "__main__":
    main()
