"""Unit tests for Kubernetes executor fault injection (Part 1)."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from skl.benchmarks.fault import ExecutorFault
from skl.config import Settings


def _fake_spark(master: str = "k8s://https://kubernetes.default.svc") -> Mock:
    spark = Mock()
    spark.sparkContext.master = master
    spark.sparkContext.applicationId = "spark-app-123"
    spark.sparkContext.uiWebUrl = "http://127.0.0.1:4040"
    return spark


def _fake_k8s_client() -> SimpleNamespace:
    return SimpleNamespace(
        V1Preconditions=lambda uid: {"uid": uid},
        V1DeleteOptions=lambda grace_period_seconds, preconditions: {
            "grace_period_seconds": grace_period_seconds,
            "preconditions": preconditions,
        },
    )


def _fake_http(
    jobs: list[dict[str, object]],
    stages: list[dict[str, object]],
    tasks: list[dict[str, object]],
) -> Mock:
    def _get(url: str, params: dict[str, str] | None = None, timeout: int = 5) -> Mock:
        response = Mock()
        response.raise_for_status = Mock()
        if url.endswith("/jobs"):
            response.json.return_value = jobs
        elif url.endswith("/stages"):
            response.json.return_value = stages
        elif url.endswith("/taskList"):
            response.json.return_value = tasks
        else:
            raise AssertionError(f"Unexpected Spark UI URL: {url}")
        return response

    http = Mock()
    http.get.side_effect = _get
    return http


def test_fault_injection_requires_kubernetes_master() -> None:
    """Local Spark masters must be rejected before starting the fault injector."""
    fault = ExecutorFault(_fake_spark(master="local[2]"), Settings())
    with pytest.raises(ValueError, match="Spark on Kubernetes"):
        fault.__enter__()


def test_find_and_delete_targets_active_shuffle_executor_with_uid_precondition() -> None:
    """Only an active benchmark reducer on a real executor pod is terminated."""
    fault = ExecutorFault(_fake_spark(), Settings(kubernetes_namespace="skl-platform"))
    http = _fake_http(
        jobs=[
            {"jobGroup": "metadata", "stageIds": [1]},
            {"jobGroup": "benchmark", "stageIds": [2, 3]},
        ],
        stages=[
            {"stageId": 2, "attemptId": 0, "shuffleReadBytes": 0},
            {"stageId": 3, "attemptId": 0, "shuffleReadBytes": 4096},
        ],
        tasks=[
            {"status": "RUNNING", "executorId": "driver", "taskId": 10, "host": "10.0.0.1"},
            {"status": "RUNNING", "executorId": "2", "taskId": 42, "host": "10.0.0.22"},
        ],
    )
    executor_pod = SimpleNamespace(
        metadata=SimpleNamespace(name="ft-loss-01-exec-2", uid="uid-exec-2"),
        status=SimpleNamespace(pod_ip="10.0.0.22"),
    )
    pods = Mock()
    pods.list_namespaced_pod.return_value = SimpleNamespace(items=[executor_pod])

    deleted = fault._find_and_delete(
        http=http,
        base="http://127.0.0.1:4040/api/v1/applications/spark-app-123",
        pods=pods,
        selector="spark-app-123",
        client=_fake_k8s_client(),
    )

    assert deleted is True
    assert fault.result["executor_id"] == "2"
    assert fault.result["stage"] == 3
    assert fault.result["task_id"] == 42
    assert fault.result["executor_pod"] == "ft-loss-01-exec-2"
    assert isinstance(fault.result["delete_requested_unix_ms"], int)
    pods.delete_namespaced_pod.assert_called_once_with(
        "ft-loss-01-exec-2",
        "skl-platform",
        body={
            "grace_period_seconds": 0,
            "preconditions": {"uid": "uid-exec-2"},
        },
        _request_timeout=8,
    )


def test_find_and_delete_matches_hostname_prefix_and_skips_non_shuffle() -> None:
    """Pod lookup works when Spark reports DNS hostname, and ignores zero-shuffle stages."""
    fault = ExecutorFault(_fake_spark(), Settings())
    no_shuffle = _fake_http(
        jobs=[{"jobGroup": "benchmark", "stageIds": [5]}],
        stages=[{"stageId": 5, "attemptId": 0, "shuffleReadBytes": 0}],
        tasks=[],
    )
    pods = Mock()
    assert (
        fault._find_and_delete(
            http=no_shuffle,
            base="http://127.0.0.1:4040/api/v1/applications/spark-app-123",
            pods=pods,
            selector="spark-app-123",
            client=_fake_k8s_client(),
        )
        is False
    )
    pods.delete_namespaced_pod.assert_not_called()

    with_dns = _fake_http(
        jobs=[{"jobGroup": "benchmark", "stageIds": [6]}],
        stages=[{"stageId": 6, "attemptId": 0, "shuffleReadBytes": 1024}],
        tasks=[
            {
                "status": "RUNNING",
                "executorId": "1",
                "taskId": 7,
                "host": "ft-loss-exec-1.skl-platform.svc.cluster.local",
            }
        ],
    )
    pod = SimpleNamespace(
        metadata=SimpleNamespace(name="ft-loss-exec-1", uid="uid-1"),
        status=SimpleNamespace(pod_ip="10.0.0.99"),
    )
    pods.list_namespaced_pod.return_value = SimpleNamespace(items=[pod])
    assert (
        fault._find_and_delete(
            http=with_dns,
            base="http://127.0.0.1:4040/api/v1/applications/spark-app-123",
            pods=pods,
            selector="spark-app-123",
            client=_fake_k8s_client(),
        )
        is True
    )
    assert fault.result["executor_pod"] == "ft-loss-exec-1"


def test_exit_raises_when_injection_missing_or_failed() -> None:
    """Context exit fails loudly if fault injection never occurred or threw an error."""
    missing = ExecutorFault(_fake_spark(), Settings())
    missing.thread = Mock()
    with pytest.raises(RuntimeError, match="No active benchmark shuffle task"):
        missing.__exit__(None, None, None)

    errored = ExecutorFault(_fake_spark(), Settings())
    errored.thread = Mock()
    errored.error = ConnectionError("k8s API unreachable")
    with pytest.raises(RuntimeError, match="Executor fault injection failed"):
        errored.__exit__(None, None, None)
