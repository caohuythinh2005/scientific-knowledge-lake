"""Reduce the evidence of one fault-tolerance run to the record committed in the repository.

The runner pipes a JSON object with the run's ``metadata``, ``result``, ``spark``, ``metrics``
and, for an executor-loss run, ``fault`` documents from the evidence bucket. The record keeps
what the recovery analysis needs: inputs, resources, the measured join, the injected fault, the
executor removal and replacement times, and the task, stage and shuffle work of the timed query.

Usage: python3 experiments/fault_tolerance/evidence.py --cohort 39gb --dataset ID --run RUN < in
"""

import argparse
import json
import sys
from typing import Any

BENCHMARK_GROUP = "benchmark"
_RESULT_KEYS = (
    "output_rows",
    "joined_rows",
    "checksum",
    "runtime_seconds",
    "cold_runtime_seconds",
    "joined_rows_per_second",
    "baseline_match",
    "runtime_delta_seconds",
    "fault_detection_ms",
)
_METADATA_KEYS = (
    "dataset_id",
    "compressed_bytes",
    "suite",
    "variant",
    "silver_namespace",
    "partitions",
    "warmup_runs",
    "baseline_id",
    "snapshot_ids",
)
_RESOURCE_KEYS = {
    "executors": "spark.executor.instances",
    "executor_cores": "spark.executor.cores",
    "executor_memory": "spark.executor.memory",
    "executor_memory_overhead": "spark.executor.memoryOverhead",
    "shuffle_partitions": "spark.sql.shuffle.partitions",
    "task_max_failures": "spark.task.maxFailures",
    "speculation": "spark.speculation",
}
_SUM_KEYS = (
    "task_attempts",
    "failed_task_attempts",
    "retried_task_attempts",
    "shuffle_read_bytes",
    "shuffle_write_bytes",
    "executor_run_ms",
    "disk_spill_bytes",
    "memory_spill_bytes",
)


def benchmark_work(metrics: dict[str, Any]) -> dict[str, Any]:
    """Sum task, stage and shuffle work over the stages of the timed query."""
    stages = [s for s in metrics.get("stages", []) if BENCHMARK_GROUP in s.get("groups", [])]
    totals: dict[str, Any] = {key: sum(s.get(key, 0) for s in stages) for key in _SUM_KEYS}
    totals["stage_attempts"] = len(stages)
    totals["resubmitted_stage_attempts"] = sum(s.get("attempt", 0) > 0 for s in stages)
    failures = sorted(
        {s["failure_reason"].splitlines()[0][:160] for s in stages if s.get("failure_reason")}
    )
    totals["failed_stage_attempts"] = sum(bool(s.get("failure_reason")) for s in stages)
    totals["stage_failure_reasons"] = failures
    return totals


def recovery(fault: dict[str, Any], metrics: dict[str, Any]) -> dict[str, Any]:
    """Time the driver's executor removal and the first replacement executor after the kill."""
    deleted = fault["delete_requested_unix_ms"]
    removal = next(
        (
            e
            for e in metrics.get("removed_executors", [])
            if e["executor_id"] == fault["executor_id"]
        ),
        None,
    )
    replacement = min(
        (
            e
            for e in metrics.get("added_executors", [])
            if e["time_ms"] >= deleted and e["executor_id"] != fault["executor_id"]
        ),
        key=lambda e: e["time_ms"],
        default=None,
    )
    return {
        **fault,
        "removal_reason": removal["reason"] if removal else None,
        "detection_ms": removal["time_ms"] - deleted if removal else None,
        "replacement_executor_id": replacement["executor_id"] if replacement else None,
        "replacement_registered_ms": replacement["time_ms"] - deleted if replacement else None,
    }


def reduce_run(cohort: str, dataset: str, run_id: str, evidence: dict[str, Any]) -> dict[str, Any]:
    """Build the committed record and check that the run used the cohort's dataset."""
    metadata = evidence["metadata"]
    if metadata.get("dataset_id") != dataset:
        raise ValueError(f"{run_id} used {metadata.get('dataset_id')}, not cohort {cohort}")
    if metadata.get("suite") != "fault_tolerance":
        raise ValueError(f"{run_id} is a {metadata.get('suite')} run, not fault_tolerance")
    configuration = evidence["spark"].get("configuration", {})
    result = evidence["result"]
    metrics = evidence["metrics"]
    record: dict[str, Any] = {
        "cohort": cohort,
        "run_id": run_id,
        "role": metadata["variant"],
        "metadata": {key: metadata.get(key) for key in _METADATA_KEYS},
        "resources": {key: configuration.get(conf) for key, conf in _RESOURCE_KEYS.items()},
        # Keep the image tag only: the registry path names the cloud project.
        "image_tag": (configuration.get("spark.kubernetes.container.image") or "").rpartition(":")[
            2
        ]
        or None,
        "spark_version": evidence["spark"].get("version"),
        "application_id": evidence["spark"].get("application_id"),
        "result": {key: result[key] for key in _RESULT_KEYS if key in result},
        "benchmark_work": benchmark_work(metrics),
    }
    if evidence.get("fault"):
        record["fault"] = recovery(evidence["fault"], metrics)
    return record


def main() -> None:
    """Read the raw evidence on stdin and print the reduced record."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohort", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--run", required=True)
    args = parser.parse_args()
    try:
        record = reduce_run(args.cohort, args.dataset, args.run, json.load(sys.stdin))
    except (KeyError, ValueError) as error:
        sys.exit(f"Invalid evidence for {args.run}: {error}")
    json.dump(record, sys.stdout, indent=2, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
