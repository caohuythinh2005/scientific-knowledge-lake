"""Submit a uniquely named SKL Kubernetes Job with explicit Spark resources."""

import argparse
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

NAMESPACE = "skl-platform"
SPARK_COMMANDS = {"silver", "gold", "benchmark", "stretch"}


def _positive_env(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _launch_options(name: str, image: str, cpu: int, memory: int, overhead: int) -> str:
    configs = (
        f"spark.kubernetes.namespace={NAMESPACE}",
        f"spark.kubernetes.container.image={image}",
        "spark.kubernetes.container.image.pullPolicy=IfNotPresent",
        'spark.kubernetes.driver.pod.name="$SKL_DRIVER_POD"',
        f"spark.kubernetes.executor.podNamePrefix={name}",
        "spark.kubernetes.executor.label.skl-role=spark-executor",
        "spark.kubernetes.executor.podTemplateFile=/opt/skl/executor-template.yaml",
        'spark.driver.host="$SKL_POD_IP"',
        "spark.driver.bindAddress=0.0.0.0",
        f"spark.kubernetes.driver.request.cores={cpu}",
        f"spark.kubernetes.driver.limit.cores={cpu}",
        f"spark.executor.instances={_positive_env('SKL_EXECUTORS', 2)}",
        f"spark.executor.cores={_positive_env('SKL_EXECUTOR_CORES', 1)}",
        f"spark.executor.memory={_positive_env('SKL_EXECUTOR_MEMORY_MIB', 2048)}m",
        f"spark.executor.memoryOverhead={_positive_env('SKL_EXECUTOR_OVERHEAD_MIB', 512)}m",
    )
    executor_cores = _positive_env("SKL_EXECUTOR_CORES", 1)
    options = " ".join(
        f"--conf {option}"
        for option in (
            *configs,
            f"spark.kubernetes.executor.request.cores={executor_cores}",
            f"spark.kubernetes.executor.limit.cores={executor_cores}",
            f"spark.driver.memoryOverhead={overhead}m",
            "spark.dynamicAllocation.enabled=false",
            "spark.ui.enabled=true",
            f"spark.sql.shuffle.partitions={_positive_env('SKL_SHUFFLE_PARTITIONS', 200)}",
            f"spark.default.parallelism={_positive_env('SKL_SHUFFLE_PARTITIONS', 200)}",
        )
    )
    return (
        'exec /opt/spark/bin/spark-submit --master "$SKL_SPARK_MASTER" --deploy-mode client '
        f'--driver-memory {memory}m {options} /opt/skl/spark_entry.py "$@"'
    )


def _submit(document: dict[str, Any], apply: bool = False) -> None:
    action = "apply" if apply else "create"
    context = os.environ.get("SKL_KUBECTL_CONTEXT")
    kubectl = ["kubectl", "--context", context] if context else ["kubectl"]
    subprocess.run(
        [*kubectl, "-n", NAMESPACE, action, "-f", "-"],
        input=json.dumps(document),
        text=True,
        check=True,
    )


def main() -> None:
    """Create a Spark driver or ingestion Job and optionally mount a locked subset."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--locked-manifest", type=Path)
    parser.add_argument("--gold-sql-dir", type=Path)
    parser.add_argument("job_name")
    parser.add_argument("command", choices=(*sorted(SPARK_COMMANDS), "ingest", "publish-fixture"))
    arguments, remaining = parser.parse_known_args()
    name = arguments.job_name
    if not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,35}[a-z0-9])?", name):
        parser.error("Use a lowercase Job name of at most 37 characters")
    if (arguments.command == "ingest") != (arguments.locked_manifest is not None):
        parser.error("Pass --locked-manifest only for the ingest command")
    if arguments.gold_sql_dir is not None and arguments.command != "gold":
        parser.error("Pass --gold-sql-dir only for the gold command")
    if "--" in remaining:
        remaining.remove("--")
    image = os.environ.get("SKL_SPARK_IMAGE", "skl/spark:dev")
    if not re.fullmatch(r"[a-zA-Z0-9._/@:+-]+", image):
        parser.error("Invalid SKL_SPARK_IMAGE")
    is_spark = arguments.command in SPARK_COMMANDS
    cpu = _positive_env("SKL_DRIVER_CORES", 1)
    memory = _positive_env("SKL_DRIVER_MEMORY_MIB", 2048) if is_spark else 512
    overhead = _positive_env("SKL_DRIVER_OVERHEAD_MIB", 512) if is_spark else 128
    command = (
        ["/bin/bash", "-ec", _launch_options(name, image, cpu, memory, overhead), "--"]
        if is_spark
        else ["/opt/skl-venv/bin/python", "-m", "skl.cli"]
    )
    mounts = []
    volumes = []
    if arguments.locked_manifest:
        path = arguments.locked_manifest
        if path.stat().st_size > 900_000:
            parser.error("The manifest exceeds the Kubernetes ConfigMap size budget")
        _submit(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": f"{name}-subset"},
                "immutable": True,
                "data": {"subset.json": path.read_text()},
            },
            apply=True,
        )
        mounts.append({"name": "subset", "mountPath": "/opt/skl/subset", "readOnly": True})
        volumes.append({"name": "subset", "configMap": {"name": f"{name}-subset"}})
        remaining.insert(0, "/opt/skl/subset/subset.json")
    if arguments.gold_sql_dir:
        definitions = {
            path.name: path.read_text(encoding="utf-8")
            for path in sorted(arguments.gold_sql_dir.glob("*.sql"))
        }
        if not definitions:
            parser.error("The Gold SQL directory has no .sql files")
        if len(json.dumps(definitions).encode()) > 900_000:
            parser.error("The Gold SQL files exceed the Kubernetes ConfigMap size budget")
        _submit(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": f"{name}-sql"},
                "immutable": True,
                "data": definitions,
            },
            apply=True,
        )
        mounts.append({"name": "gold-sql", "mountPath": "/opt/skl/gold-sql", "readOnly": True})
        volumes.append({"name": "gold-sql", "configMap": {"name": f"{name}-sql"}})
        remaining.extend(("--gold-sql-root", "/opt/skl/gold-sql"))
    resources = {"cpu": str(cpu), "memory": f"{memory + overhead}Mi"}
    event_logs = os.environ.get("SKL_KEEP_SPARK_EVENT_LOGS", "false").lower()
    if event_logs not in {"true", "false"}:
        parser.error("SKL_KEEP_SPARK_EVENT_LOGS must be true or false")
    _submit(
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": name},
            "spec": {
                "backoffLimit": 0,
                "template": {
                    "metadata": {"labels": {"app": "skl-job"}},
                    "spec": {
                        "restartPolicy": "Never",
                        "serviceAccountName": "skl-spark",
                        "automountServiceAccountToken": is_spark,
                        "containers": [
                            {
                                "name": "driver" if is_spark else "ingestion",
                                "image": image,
                                "imagePullPolicy": "IfNotPresent",
                                "command": command,
                                "args": [arguments.command, *remaining],
                                "resources": {"requests": resources, "limits": resources},
                                "envFrom": [
                                    {"configMapRef": {"name": "skl-platform"}},
                                    {"secretRef": {"name": "skl-storage"}},
                                ],
                                "env": [
                                    {"name": "SKL_KEEP_SPARK_EVENT_LOGS", "value": event_logs},
                                    {
                                        "name": "SKL_DRIVER_POD",
                                        "valueFrom": {
                                            "fieldRef": {"fieldPath": "metadata.name"},
                                        },
                                    },
                                    {
                                        "name": "SKL_POD_IP",
                                        "valueFrom": {
                                            "fieldRef": {"fieldPath": "status.podIP"},
                                        },
                                    },
                                ],
                                "volumeMounts": mounts,
                            }
                        ],
                        "volumes": volumes,
                    },
                },
            },
        }
    )


if __name__ == "__main__":
    main()
