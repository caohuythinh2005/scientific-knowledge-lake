"""Aggregate Spark listener events into run, stage, and SQL scan metrics."""

import json
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from statistics import median, pvariance, quantiles
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

from pyspark.sql import SparkSession

from skl.config import Settings
from skl.utils.artifacts import Artifacts
from skl.utils.spark_session import build_spark_session


def _events(directory: Path) -> Iterator[dict[str, Any]]:
    for event_log in sorted(directory.iterdir()):
        if event_log.is_file() and not event_log.name.startswith("."):
            with event_log.open() as source:
                for line in source:
                    yield json.loads(line)


def _plan_metrics(node: dict[str, Any], target: dict[int, tuple[str, str]]) -> None:
    for metric in node.get("metrics", ()):
        target[metric["accumulatorId"]] = node["nodeName"], metric["name"]
    for child in node.get("children", ()):
        _plan_metrics(child, target)


def _stage_summary(tasks: list[dict[str, Any]]) -> dict[str, Any]:
    duration = [task["duration_ms"] for task in tasks]
    p95 = quantiles(duration, n=20, method="inclusive")[18] if len(duration) > 1 else duration[0]
    shuffle_read = [task["shuffle_read_bytes"] for task in tasks]
    return {
        "task_attempts": len(tasks),
        "failed_task_attempts": sum(not task["success"] for task in tasks),
        "retried_task_attempts": sum(task["attempt"] > 0 for task in tasks),
        "duration_min_ms": min(duration),
        "duration_median_ms": median(duration),
        "duration_p95_ms": p95,
        "duration_max_ms": max(duration),
        "straggler_ratio_max_over_median": max(duration) / median(duration)
        if median(duration)
        else None,
        "shuffle_read_variance": pvariance(shuffle_read),
        "peak_task_execution_memory_bytes": max(task["peak_execution_memory"] for task in tasks),
        **{
            field: sum(task[field] for task in tasks)
            for field in (
                "executor_run_ms",
                "executor_cpu_ns",
                "shuffle_read_bytes",
                "shuffle_write_bytes",
                "input_rows",
                "input_bytes",
                "disk_spill_bytes",
                "memory_spill_bytes",
            )
        },
    }


def summarize_events(directory: Path) -> dict[str, Any]:
    """Read processed and failed task attempts, SQL metrics, and executor removals."""
    tasks_by_stage: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    sql_plans: dict[int, dict[int, tuple[str, str]]] = defaultdict(dict)
    task_accumulators: dict[int, int] = defaultdict(int)
    driver_accumulators: dict[int, int] = {}
    job_stages: dict[str, set[int]] = defaultdict(set)
    stage_info = {}
    executor_peaks: dict[str, dict[str, int]] = defaultdict(dict)
    added = []
    removed = []
    for event in _events(directory):
        kind = event["Event"].rsplit(".", 1)[-1]
        if kind == "SparkListenerJobStart":
            group = (event.get("Properties") or {}).get("spark.jobGroup.id", "pipeline")
            job_stages[group].update(event["Stage IDs"])
        elif kind in {"SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"}:
            _plan_metrics(event["sparkPlanInfo"], sql_plans[event["executionId"]])
        elif kind == "SparkListenerDriverAccumUpdates":
            driver_accumulators.update(dict(event["accumUpdates"]))
        elif kind == "SparkListenerExecutorAdded":
            added.append(
                {
                    "executor_id": event["Executor ID"],
                    "time_ms": event["Timestamp"],
                    "host": event["Executor Info"]["Host"],
                    "cores": event["Executor Info"]["Total Cores"],
                }
            )
        elif kind == "SparkListenerExecutorRemoved":
            removed.append(
                {
                    "executor_id": event["Executor ID"],
                    "reason": event["Removed Reason"],
                    "time_ms": event["Timestamp"],
                }
            )
        elif kind == "SparkListenerStageExecutorMetrics":
            peak = executor_peaks[event["Executor ID"]]
            for metric, value in event["Executor Metrics"].items():
                peak[metric] = max(peak.get(metric, 0), value)
        elif kind == "SparkListenerStageCompleted":
            info = event["Stage Info"]
            stage_info[(info["Stage ID"], info["Stage Attempt ID"])] = {
                "stage_name": info["Stage Name"],
                "parent_stage_ids": info.get("Parent IDs", []),
                "stage_runtime_ms": info.get("Completion Time", 0) - info.get("Submission Time", 0),
                "failure_reason": info.get("Failure Reason"),
            }
        elif kind == "SparkListenerTaskEnd":
            info = event["Task Info"]
            metrics = event.get("Task Metrics") or {}
            shuffle_read = metrics.get("Shuffle Read Metrics", {})
            success = event["Task End Reason"]["Reason"] == "Success"
            if success:
                for item in info.get("Accumulables", ()):
                    value = item.get("Update")
                    if isinstance(value, int) or (isinstance(value, str) and value.isdigit()):
                        task_accumulators[item["ID"]] += int(value)
            tasks_by_stage[(event["Stage ID"], event["Stage Attempt ID"])].append(
                {
                    "success": success,
                    "attempt": info["Attempt"],
                    "duration_ms": info["Finish Time"] - info["Launch Time"],
                    "executor_run_ms": metrics.get("Executor Run Time", 0),
                    "executor_cpu_ns": metrics.get("Executor CPU Time", 0),
                    "peak_execution_memory": metrics.get("Peak Execution Memory", 0),
                    "shuffle_read_bytes": shuffle_read.get("Local Bytes Read", 0)
                    + shuffle_read.get("Remote Bytes Read", 0),
                    "shuffle_write_bytes": metrics.get("Shuffle Write Metrics", {}).get(
                        "Shuffle Bytes Written",
                        0,
                    ),
                    "input_rows": metrics.get("Input Metrics", {}).get("Records Read", 0),
                    "input_bytes": metrics.get("Input Metrics", {}).get("Bytes Read", 0),
                    "disk_spill_bytes": metrics.get("Disk Bytes Spilled", 0),
                    "memory_spill_bytes": metrics.get("Memory Bytes Spilled", 0),
                }
            )
    return {
        "stages": [
            {
                "stage": stage,
                "attempt": attempt,
                "groups": [group for group, stages in job_stages.items() if stage in stages],
                **stage_info.get((stage, attempt), {}),
                **_stage_summary(tasks),
            }
            for (stage, attempt), tasks in sorted(tasks_by_stage.items())
        ],
        "executor_peak_metrics": dict(executor_peaks),
        "added_executors": added,
        "removed_executors": removed,
        "sql_scan_metrics": [
            {
                "execution_id": execution,
                "node": node,
                "metric": metric,
                "value": driver_accumulators.get(key, task_accumulators.get(key)),
            }
            for execution, metrics in sorted(sql_plans.items())
            for key, (node, metric) in metrics.items()
            if "scan" in node.lower()
        ],
    }


@contextmanager
def measured_session(
    settings: Settings,
    run_id: str,
    evidence: Artifacts,
    extra_conf: dict[str, str] | None = None,
) -> Iterator[SparkSession]:
    """Record effective public Spark settings and publish metrics after the context stops."""
    with TemporaryDirectory(prefix="skl-events-") as folder:
        directory = Path(folder)
        spark = build_spark_session(
            run_id,
            settings,
            {
                **(extra_conf or {}),
                "spark.eventLog.enabled": "true",
                "spark.eventLog.dir": directory.as_uri(),
                "spark.eventLog.compress": "false",
                "spark.eventLog.logStageExecutorMetrics": "true",
            },
        )
        keys = (
            "spark.executor.instances",
            "spark.executor.cores",
            "spark.executor.memory",
            "spark.executor.memoryOverhead",
            "spark.driver.memory",
            "spark.driver.memoryOverhead",
            "spark.kubernetes.executor.request.cores",
            "spark.kubernetes.executor.limit.cores",
            "spark.kubernetes.driver.request.cores",
            "spark.kubernetes.driver.limit.cores",
            "spark.dynamicAllocation.enabled",
            "spark.sql.shuffle.partitions",
            "spark.sql.adaptive.enabled",
            "spark.sql.adaptive.skewJoin.enabled",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes",
            "spark.sql.autoBroadcastJoinThreshold",
            "spark.sql.adaptive.autoBroadcastJoinThreshold",
            "spark.sql.join.preferSortMergeJoin",
            "spark.sql.adaptive.coalescePartitions.enabled",
            "spark.speculation",
            "spark.shuffle.compress",
            "spark.task.maxFailures",
            "spark.kubernetes.container.image",
        )
        core_conf = dict(spark.sparkContext.getConf().getAll())
        public_conf = {key: core_conf.get(key) for key in keys}
        for key in keys:
            if key.startswith("spark.sql."):
                public_conf[key] = spark.conf.get(key, None)
        evidence.write_json(
            "spark.json",
            {
                "version": spark.version,
                "master": spark.sparkContext.master,
                "application_id": spark.sparkContext.applicationId,
                "configuration": public_conf,
            },
        )
        start = perf_counter()
        try:
            yield spark
        finally:
            runtime = perf_counter() - start
            spark.stop()
            if settings.keep_spark_event_logs:
                for event_log in directory.iterdir():
                    if event_log.is_file() and not event_log.name.startswith("."):
                        evidence.write_file(f"raw_logs/{event_log.name}", event_log)
            evidence.write_json(
                "metrics.json",
                {
                    "pipeline_runtime_seconds": runtime,
                    **summarize_events(directory),
                },
            )
