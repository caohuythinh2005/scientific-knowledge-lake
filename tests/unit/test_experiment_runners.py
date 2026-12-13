"""Unit tests for the Part 3 experiment runners, using a fake kubectl."""

import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from skl.benchmarks.workloads import run_benchmark
from skl.config import Settings

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="The runners need a POSIX bash")

REPO = Path(__file__).resolve().parents[2]
DATASET = "openalex-2026-10-14-abc"

# Stores each created Job as a file holding its state, so `get job` can report it. FAKE_FLAKY drops
# every second call; a dropped create has still reached the server.
FAKE_KUBECTL = r"""#!/usr/bin/env bash
calls=$(($(cat "$FAKE_DIR/calls" 2>/dev/null || echo 0) + 1))
echo "$calls" >"$FAKE_DIR/calls"
drop=0
[[ -z "${FAKE_FLAKY:-}" ]] || drop=$((calls % 2))
case "$*" in *create*) ;; *) ((drop == 0)) || exit 1 ;; esac
case "$*" in
  *"get nodes"*)
    for ((i = 0; i < ${FAKE_NODES:-3}; i++)); do echo "node$i Ready <none> 1d v1"; done ;;
  *create*)
    name=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["name"])')
    echo "$name" >>"$FAKE_DIR/created"
    echo "${FAKE_RESULT:-Complete}" >"$FAKE_DIR/job-$name"
    exit "$drop"
    ;;
  *"get job "*)
    [[ -z "${FAKE_DOWN:-}" ]] || exit 1
    name=$(sed -E 's/.*get job ([^ ]+).*/\1/' <<<"$*")
    [[ ! -f "$FAKE_DIR/job-$name" ]] || printf '%s|%s' "$name" "$(cat "$FAKE_DIR/job-$name")"
    ;;
  *logs*) echo "driver log line" ;;
esac
"""


@pytest.fixture
def cluster(tmp_path: Path) -> Path:
    tool = tmp_path / "kubectl"
    tool.write_text(FAKE_KUBECTL)
    tool.chmod(0o755)
    return tmp_path


def run(cluster: Path, suite: str, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(REPO / "experiments" / suite / "run.sh"), *args],
        env={
            "PATH": f"{cluster}:{os.environ['PATH']}",
            "FAKE_DIR": str(cluster),
            "SKL_MINIO_IMAGE": "x/minio:1",
            "SKL_SPARK_IMAGE": "x/spark:1",
            "SKL_SUPERSET_IMAGE": "x/superset:1",
            "POLL_SECONDS": "0",
            "API_RETRIES": "3",
            "PREFIX": "pytest",
            **env,
        },
        capture_output=True,
        text=True,
        timeout=120,
    )


def jobs(output: str) -> list[str]:
    return re.findall(r"submit\.py (\S+) benchmark", output)


@pytest.fixture(autouse=True)
def _clean_records() -> Iterator[None]:
    yield
    for record in (REPO / "output" / "experiments").glob("pytest_*_runs.txt"):
        record.unlink()


def test_jobs_warm_up_inside_the_session_by_default(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, DRY_RUN="true", REPS="1")
    assert len(jobs(result.stdout)) == result.stdout.count("--warmup-runs 2") == 3
    assert "pytest-w-" not in result.stdout


def test_cold_join_discards_a_job_then_rotates_variants(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, DRY_RUN="true", REPS="2", WARMUP_RUNS="0")
    assert result.returncode == 0, result.stderr
    assert jobs(result.stdout) == [
        "pytest-w-sort-merge",
        "pytest-w-broadcast",
        "pytest-w-repartition",
        "pytest-r1-sort-merge",
        "pytest-r1-broadcast",
        "pytest-r1-repartition",
        "pytest-r2-broadcast",
        "pytest-r2-repartition",
        "pytest-r2-sort-merge",
    ]
    assert "-w-" not in result.stdout.split("Measured run IDs:")[1]


def test_skew_tuning_reaches_only_its_variant(cluster: Path) -> None:
    result = run(
        cluster, "skew_mitigation", DATASET, DRY_RUN="true", SKEW_THRESHOLD="1m", SALT_BUCKETS="32"
    )
    for line in result.stdout.splitlines():
        if line.startswith("[dry-run]"):
            assert ("--skew-threshold 1m" in line) == (" aqe " in line)
            assert ("--salt-buckets 32" in line) == (" salted " in line)


def test_peer_workload_selects_its_suite(cluster: Path) -> None:
    result = run(
        cluster,
        "skew_mitigation",
        DATASET,
        DRY_RUN="true",
        WORKLOAD="peers",
        PEER_SAMPLE="256",
        SALT_BUCKETS="32",
        SKEW_THRESHOLD="1m",
    )
    for line in result.stdout.splitlines():
        if line.startswith("[dry-run]"):
            assert ("--salt-buckets 32" in line) == (" salted" in line)
            assert ("--skew-threshold 1m" in line) == (" aqe" in line)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("benchmark skew_peers ") == 18
    assert result.stdout.count("--peer-sample 256") == 18
    for variant in ("aqe_raw", "salted_hot", "broadcast_hot"):
        assert result.stdout.count(f"benchmark skew_peers {variant} ") == 3


def test_variants_select_a_subset_in_order(cluster: Path) -> None:
    result = run(
        cluster,
        "skew_mitigation",
        DATASET,
        DRY_RUN="true",
        WORKLOAD="peers",
        REPS="1",
        VARIANTS="broadcast_hot sort_merge",
        PREFIX="pytest",
    )
    assert result.returncode == 0, result.stderr
    assert jobs(result.stdout) == ["pytest-r1-broadcast-hot", "pytest-r1-sort-merge"]


def test_citation_join_runs_its_three_strategies(cluster: Path) -> None:
    result = run(cluster, "citation_join", DATASET, DRY_RUN="true", REPS="2")
    assert result.returncode == 0, result.stderr
    assert jobs(result.stdout) == [
        "pytest-r1-sort-merge",
        "pytest-r1-shuffle-hash",
        "pytest-r1-broadcast",
        "pytest-r2-shuffle-hash",
        "pytest-r2-broadcast",
        "pytest-r2-sort-merge",
    ]
    assert result.stdout.count("benchmark citation_join ") == 6
    subset = run(cluster, "citation_join", DATASET, DRY_RUN="true", REPS="1", VARIANTS="broadcast")
    assert jobs(subset.stdout) == ["pytest-r1-broadcast"]
    wrong = run(cluster, "citation_join", DATASET, DRY_RUN="true", VARIANTS="salted")
    assert wrong.returncode != 0 and not jobs(wrong.stdout)


def test_scale_out_covers_every_cohort_and_executor_count(cluster: Path) -> None:
    result = run(
        cluster,
        "scale_out",
        DRY_RUN="true",
        REPS="1",
        COHORTS="05gb:ds5:silver_05gb 20gb:ds20:silver_20gb",
    )
    assert result.returncode == 0, result.stderr
    assert jobs(result.stdout) == [
        *(f"pytest-r1-{size}-e{count}" for size in ("05gb", "20gb") for count in (1, 2, 4)),
    ]
    line = next(item for item in result.stdout.splitlines() if "r1-20gb-e4 benchmark" in item)
    assert "SKL_EXECUTORS=4" in line and " ds20 " in line and "silver_20gb" in line


@pytest.mark.parametrize(
    ("suite", "env"),
    [
        ("join_strategy", {}),
        ("scale_out", {}),
        ("scale_out", {"COHORTS": "05gb:missing-namespace"}),
        ("join_strategy", {"SKL_DATASET_ID": DATASET, "REPS": "0"}),
        ("join_strategy", {"SKL_DATASET_ID": DATASET, "PREFIX": "x" * 40}),
        ("join_strategy", {"SKL_DATASET_ID": DATASET, "WARMUP_RUNS": "some"}),
        ("skew_mitigation", {"SKL_DATASET_ID": DATASET, "WORKLOAD": "unknown"}),
        ("skew_mitigation", {"SKL_DATASET_ID": DATASET, "VARIANTS": "salted_hot"}),
        ("skew_mitigation", {"SKL_DATASET_ID": DATASET, "WORKLOAD": "peers", "VARIANTS": " "}),
    ],
)
def test_bad_input_stops_before_any_job(cluster: Path, suite: str, env: dict[str, str]) -> None:
    result = run(cluster, suite, DRY_RUN="true", **env)
    assert result.returncode != 0
    assert jobs(result.stdout) == []


def test_paused_cluster_is_reported(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, FAKE_NODES="0")
    assert result.returncode != 0 and "cloud-resume" in result.stderr


def test_failed_job_stops_the_experiment(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, FAKE_RESULT="FailureTarget Failed")
    assert result.returncode != 0 and "driver log line" in result.stderr
    assert (cluster / "created").read_text().split() == ["pytest-r1-sort-merge"]


def test_rerun_with_same_prefix_resumes(cluster: Path) -> None:
    (cluster / "job-pytest-r1-sort-merge").write_text("Complete")
    (cluster / "job-pytest-r1-broadcast").write_text("Complete")
    result = run(cluster, "join_strategy", DATASET, REPS="2")
    assert result.returncode == 0, result.stderr
    assert (cluster / "created").read_text().split() == [
        "pytest-r1-repartition",
        "pytest-r2-broadcast",
        "pytest-r2-repartition",
        "pytest-r2-sort-merge",
    ]


def test_dropped_connections_neither_stop_nor_duplicate_jobs(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, REPS="1", FAKE_FLAKY="1")
    assert result.returncode == 0, result.stderr
    created = (cluster / "created").read_text().split()
    assert len(created) == len(set(created)) == 3


def test_unreachable_api_never_submits(cluster: Path) -> None:
    result = run(cluster, "join_strategy", DATASET, FAKE_DOWN="1")
    assert result.returncode != 0 and "PREFIX=pytest" in result.stderr
    assert not (cluster / "created").exists()


@pytest.mark.parametrize(
    "bad",
    [
        {"skew_threshold": "lots"},
        {"advisory_size": "0m"},
        {"skew_factor": 0.0},
        {"salt_buckets": 1},
        {"warmup_runs": -1},
        {"peer_sample": 0},
    ],
)
def test_invalid_tuning_is_rejected(bad: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="Skew mitigation|Spark size|Warm-up runs"):
        run_benchmark(Settings(), None, "run", "skew_mitigation", "aqe", "silver", 200, 2023, **bad)
