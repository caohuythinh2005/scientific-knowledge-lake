"""Inject one executor loss during an active Spark shuffle on Kubernetes."""

from threading import Event, Thread
from time import time
from typing import Any

import requests
from pyspark.sql import SparkSession

from skl.config import Settings


class ExecutorFault:
    """Locate an active reducer, then delete its executor pod with a UID precondition."""

    def __init__(self, spark: SparkSession, settings: Settings) -> None:
        self.spark = spark
        self.namespace = settings.kubernetes_namespace
        self.stop = Event()
        self.result: dict[str, Any] = {}
        self.error: Exception | None = None
        self.thread = Thread(target=self._run, daemon=True)

    def __enter__(self) -> "ExecutorFault":
        if not (self.spark.sparkContext.master or "").startswith("k8s://"):
            raise ValueError("Executor fault injection requires Spark on Kubernetes")
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        self.thread.join()
        if self.error is not None:
            raise RuntimeError("Executor fault injection failed") from self.error
        if not self.result:
            raise RuntimeError("No active benchmark shuffle task was available for fault injection")

    def _run(self) -> None:
        from kubernetes import client, config

        try:
            config.load_incluster_config()
            with client.ApiClient() as api, requests.Session() as http:
                pods = client.CoreV1Api(api)
                context = self.spark.sparkContext
                selector = context.applicationId
                base = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}"
                while not self.stop.wait(0.5):
                    if self._find_and_delete(http, base, pods, selector, client):
                        return
        except Exception as error:
            self.error = error

    def _find_and_delete(
        self,
        http: requests.Session,
        base: str,
        pods: Any,
        selector: str,
        client: Any,
    ) -> bool:
        jobs = http.get(f"{base}/jobs", params={"status": "RUNNING"}, timeout=5)
        jobs.raise_for_status()
        selected = {
            stage
            for job in jobs.json()
            if job.get("jobGroup") == "benchmark"
            for stage in job["stageIds"]
        }
        if not selected:
            return False
        stages = http.get(f"{base}/stages", params={"status": "ACTIVE"}, timeout=5)
        stages.raise_for_status()
        for stage in stages.json():
            if stage["stageId"] not in selected or stage.get("shuffleReadBytes", 0) <= 0:
                continue
            path = f"{base}/stages/{stage['stageId']}/{stage['attemptId']}/taskList"
            tasks = http.get(path, params={"status": "RUNNING", "length": "100"}, timeout=5)
            tasks.raise_for_status()
            for task in tasks.json():
                if task["status"] != "RUNNING" or task["executorId"] == "driver":
                    continue
                candidates = pods.list_namespaced_pod(
                    self.namespace,
                    label_selector=f"spark-app-selector={selector},spark-role=executor",
                    _request_timeout=5,
                ).items
                pod = next(
                    (
                        candidate
                        for candidate in candidates
                        if task["host"] in (candidate.status.pod_ip, candidate.metadata.name)
                        or task["host"].split(".")[0] == candidate.metadata.name
                    ),
                    None,
                )
                if pod is None:
                    continue
                timestamp = time()
                pods.delete_namespaced_pod(
                    pod.metadata.name,
                    self.namespace,
                    body=client.V1DeleteOptions(
                        grace_period_seconds=0,
                        preconditions=client.V1Preconditions(uid=pod.metadata.uid),
                    ),
                    _request_timeout=8,
                )
                self.result = {
                    "executor_id": task["executorId"],
                    "stage": stage["stageId"],
                    "task_id": task["taskId"],
                    "executor_pod": pod.metadata.name,
                    "delete_requested_unix_ms": round(timestamp * 1000),
                }
                return True
        return False
