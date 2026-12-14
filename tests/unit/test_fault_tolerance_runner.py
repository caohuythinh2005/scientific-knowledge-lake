"""Check the OpenAlex executor-loss runner, its evidence records and the summary."""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
DATASET = "openalex-2026-10-14-9f8e156f9d113d7771c5d717"  # configs/scale/05gb.lock.json


def _module(name: str) -> ModuleType:
    path = REPO / "experiments" / "fault_tolerance" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"fault_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _evidence(variant: str, runtime: float, *, baseline_id: str | None = None) -> dict[str, Any]:
    benchmark = {
        "groups": ["benchmark"],
        "attempt": 0,
        "task_attempts": 200,
        "failed_task_attempts": 0,
        "retried_task_attempts": 0,
        "shuffle_read_bytes": 4_000_000_000,
        "shuffle_write_bytes": 4_000_000_000,
        "executor_run_ms": 60_000,
        "disk_spill_bytes": 0,
        "memory_spill_bytes": 0,
    }
    stages = [benchmark, {**benchmark, "groups": ["warmup"], "shuffle_read_bytes": 9}]
    evidence: dict[str, Any] = {
        "metadata": {
            "dataset_id": DATASET,
            "compressed_bytes": 4_210_000_000,
            "suite": "fault_tolerance",
            "variant": variant,
            "partitions": 200,
            "silver_namespace": "silver_05gb",
            "warmup_runs": 2,
            "baseline_id": baseline_id,
            "snapshot_ids": {"works": 1},
        },
        "result": {"output_rows": 10, "joined_rows": 99, "checksum": 7, "runtime_seconds": runtime},
        "spark": {"version": "3.5.6", "configuration": {"spark.executor.instances": "2"}},
        "metrics": {"stages": stages, "added_executors": [], "removed_executors": []},
        "fault": None,
    }
    if variant == "executor_loss":
        evidence["result"] |= {"baseline_match": True, "runtime_delta_seconds": 6.0}
        evidence["fault"] = {
            "executor_id": "2",
            "stage": 7,
            "task_id": 41,
            "executor_pod": "x-exec-2",
            "delete_requested_unix_ms": 1_000_000,
        }
        evidence["metrics"]["stages"] = [
            *stages,
            {
                **benchmark,
                "attempt": 1,
                "task_attempts": 30,
                "failed_task_attempts": 3,
                "retried_task_attempts": 30,
                "shuffle_read_bytes": 1_000_000_000,
                "failure_reason": "FetchFailed(BlockManagerId(2, 10.0.0.9))\nstack",
            },
        ]
        evidence["metrics"]["added_executors"] = [
            {"executor_id": "1", "time_ms": 900_000},
            {"executor_id": "3", "time_ms": 1_012_500},
        ]
        evidence["metrics"]["removed_executors"] = [
            {"executor_id": "2", "time_ms": 1_000_800, "reason": "Pod deleted"},
        ]
    return evidence


def test_loss_record_measures_recovery_and_repeated_work() -> None:
    evidence = _module("evidence")
    record = evidence.reduce_run(
        "05gb", DATASET, "ft-1-loss", _evidence("executor_loss", 16.0, baseline_id="ft-1-base")
    )
    assert record["role"] == "executor_loss"
    assert record["resources"]["executors"] == "2"
    assert record["fault"]["detection_ms"] == 800
    assert record["fault"]["replacement_executor_id"] == "3"
    assert record["fault"]["replacement_registered_ms"] == 12_500
    work = record["benchmark_work"]
    assert (work["stage_attempts"], work["resubmitted_stage_attempts"]) == (2, 1)
    assert (work["failed_task_attempts"], work["retried_task_attempts"]) == (3, 30)
    assert work["shuffle_read_bytes"] == 5_000_000_000  # warm-up stages are excluded
    assert work["stage_failure_reasons"] == ["FetchFailed(BlockManagerId(2, 10.0.0.9))"]


def test_record_rejects_another_dataset_or_suite() -> None:
    evidence = _module("evidence")
    with pytest.raises(ValueError, match="not cohort"):
        evidence.reduce_run("20gb", "openalex-other", "ft-1-base", _evidence("baseline", 10.0))
    wrong = _evidence("baseline", 10.0)
    wrong["metadata"]["suite"] = "join_strategy"
    with pytest.raises(ValueError, match="not fault_tolerance"):
        evidence.reduce_run("05gb", DATASET, "ft-1-base", wrong)


def test_summary_pairs_loss_runs_with_their_baselines(tmp_path: Path) -> None:
    evidence, summary = _module("evidence"), _module("summarize")
    runs = {
        "ft-1-base": _evidence("baseline", 10.0),
        "ft-1-loss": _evidence("executor_loss", 16.0, baseline_id="ft-1-base"),
        "ft-2-loss": _evidence("executor_loss", 12.0, baseline_id="ft-missing"),
    }
    (tmp_path / "05gb").mkdir()
    for run, raw in runs.items():
        record = evidence.reduce_run("05gb", DATASET, run, raw)
        (tmp_path / "05gb" / f"{run}.json").write_text(json.dumps(record), encoding="utf-8")
    report = summary.render(summary.load(tmp_path))
    assert (
        "| 05gb | 4.21 | 2 | 10.0 | 16.0 | +6.0 s (+60%) | 7 | 0.8 | 12.5 | 3 | 30 | 1 |" in report
    )
    assert "| 05gb | 1 | 10.0 | +60% | 0.8 | 12.5 | 1/1 |" in report
    assert "Unpaired runs (not in the tables): ft-2-loss." in report


# A fake kubectl with one Silver cohort, an evidence bucket and Jobs that complete on creation.
FAKE_KUBECTL = r"""#!/usr/bin/env bash
args="$*"
echo "$args" >>"$FAKE_DIR/calls"
case "$args" in
  *"exec deploy/trino-coordinator"*)
    for table in works work_authorships institutions; do
      printf '%s\t%s\n' "$table" "$FAKE_OWNER"
    done ;;
  *"wait --for=condition=Available"*) ;;
  *"get configmap skl-platform"*) printf 's3://lake/evidence' ;;
  *"get jobs"*)
    count=$(($(cat "$FAKE_DIR/busy" 2>/dev/null || echo 0)))
    if ((count > 0)); then echo "$((count - 1))" >"$FAKE_DIR/busy"; echo st-other-pr; fi ;;
  *"create -f -"*)
    name=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["name"])')
    echo "$name" >>"$FAKE_DIR/created"
    echo Complete >"$FAKE_DIR/job-$name" ;;
  *"get job "*)
    name=$(sed -E 's/.*get job ([^ ]+).*/\1/' <<<"$args")
    [[ ! -f "$FAKE_DIR/job-$name" ]] || printf '%s %s ' "$name" "$(cat "$FAKE_DIR/job-$name")" ;;
  *"exec minio-0"*)
    cat "$FAKE_DIR/evidence-${args##* }" ;;
esac
"""


@pytest.mark.skipif(sys.platform == "win32", reason="The runner needs a POSIX bash")
def test_runner_pairs_jobs_waits_for_idle_and_copies_evidence(tmp_path: Path) -> None:
    tool = tmp_path / "kubectl"
    tool.write_text(FAKE_KUBECTL)
    tool.chmod(0o755)
    for role, raw in (
        ("base", _evidence("baseline", 10.0)),
        ("loss", _evidence("executor_loss", 16.0, baseline_id="ft-test-05gb-1-base")),
    ):
        (tmp_path / f"evidence-ft-test-05gb-1-{role}").write_text(json.dumps(raw))
    (tmp_path / "busy").write_text("2")  # another runner's Job is active for two polls
    results = tmp_path / "results"
    env = {
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "FAKE_DIR": str(tmp_path),
        "FAKE_OWNER": DATASET,
        "SKL_KUBECTL_CONTEXT": "test",
        "SKL_SPARK_IMAGE": "registry/spark:test",
        "SKL_FAULT_RESULTS_DIR": str(results),
        "SKL_KUBE_POLL_SECONDS": "1",
    }
    command = [
        "bash",
        str(REPO / "scripts/kubernetes/run-fault-tolerance.sh"),
        "05gb",
        "--trials",
        "1",
        "--prefix",
        "ft-test",
        "--idle-seconds",
        "1",
    ]
    completed = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
    assert completed.returncode == 0, completed.stderr
    created = (tmp_path / "created").read_text().split()
    assert created == ["ft-test-05gb-1-base", "ft-test-05gb-1-loss"]
    assert "Waiting for an idle cluster; active: st-other-pr" in completed.stdout
    loss = json.loads((results / "05gb" / "ft-test-05gb-1-loss.json").read_text())
    assert loss["fault"]["replacement_registered_ms"] == 12_500
    assert (results / "05gb" / "ft-test-05gb-1-base.json").is_file()

    # A rerun with the same prefix keeps the completed Jobs and submits nothing.
    rerun = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
    assert rerun.returncode == 0, rerun.stderr
    assert (tmp_path / "created").read_text().split() == created
    assert rerun.stdout.count("already completed") == 2

    env["FAKE_OWNER"] = "openalex-other"
    wrong = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
    assert wrong.returncode != 0
    assert "belongs to openalex-other" in wrong.stderr
