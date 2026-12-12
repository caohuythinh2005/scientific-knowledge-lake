"""Unit tests for Kubernetes Job submission helper (Part 1)."""

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest


def _load_submit_module() -> ModuleType:
    script = Path(__file__).resolve().parents[2] / "scripts" / "kubernetes" / "submit.py"
    spec = importlib.util.spec_from_file_location("skl_k8s_submit", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "image",
    [
        "us-central1-docker.pkg.dev/skl-project/skl/spark:v1",
        "registry.example.org/skl/spark:v1",
    ],
)
def test_submit_spark_job_builds_explicit_resources_and_spark_flags(
    monkeypatch: pytest.MonkeyPatch,
    image: str,
) -> None:
    """Spark jobs mount the service account token and apply resource requests/limits."""
    submit = _load_submit_module()
    submitted: list[tuple[dict[str, Any], bool]] = []
    monkeypatch.setattr(submit, "_submit", lambda doc, apply=False: submitted.append((doc, apply)))
    monkeypatch.setenv("SKL_SPARK_IMAGE", image)
    monkeypatch.setenv("SKL_EXECUTORS", "4")
    monkeypatch.setenv("SKL_SHUFFLE_PARTITIONS", "128")
    monkeypatch.setenv("SKL_DRIVER_CORES", "2")
    monkeypatch.setenv("SKL_DRIVER_MEMORY_MIB", "4096")
    monkeypatch.setenv("SKL_DRIVER_OVERHEAD_MIB", "512")
    monkeypatch.setattr(
        "sys.argv",
        [
            "submit.py",
            "ft-loss-01",
            "benchmark",
            "fault_tolerance",
            "executor_loss",
            "ds123",
            "ft-loss-01",
            "--",
            "--baseline-id",
            "ft-base-01",
        ],
    )

    submit.main()

    assert len(submitted) == 1
    job, apply_flag = submitted[0]
    assert apply_flag is False
    assert job["kind"] == "Job"
    assert job["metadata"]["name"] == "ft-loss-01"
    pod_spec = job["spec"]["template"]["spec"]
    assert pod_spec["automountServiceAccountToken"] is True
    container = pod_spec["containers"][0]
    assert container["name"] == "driver"
    assert container["image"] == image
    assert container["resources"]["requests"] == {"cpu": "2", "memory": "4608Mi"}
    assert container["resources"]["limits"] == {"cpu": "2", "memory": "4608Mi"}
    launch_cmd = container["command"][2]
    assert "spark.executor.instances=4" in launch_cmd
    assert "spark.sql.shuffle.partitions=128" in launch_cmd
    assert container["args"] == [
        "benchmark", "fault_tolerance", "executor_loss", "ds123", "ft-loss-01",
        "--baseline-id", "ft-base-01",
    ]


def test_submit_ingest_creates_immutable_configmap_and_mounts_manifest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Ingest jobs publish the locked manifest in an immutable ConfigMap without K8s API token."""
    submit = _load_submit_module()
    manifest = tmp_path / "subset.lock.json"
    manifest.write_text('{"version": 1}\n', encoding="utf-8")
    submitted: list[tuple[dict[str, Any], bool]] = []
    monkeypatch.setattr(submit, "_submit", lambda doc, apply=False: submitted.append((doc, apply)))
    monkeypatch.setattr(
        "sys.argv",
        ["submit.py", "--locked-manifest", str(manifest), "openalex-bronze", "ingest"],
    )

    submit.main()

    assert len(submitted) == 2
    configmap, cm_apply = submitted[0]
    job, job_apply = submitted[1]
    assert cm_apply is True
    assert configmap["kind"] == "ConfigMap"
    assert configmap["immutable"] is True
    assert configmap["metadata"]["name"] == "openalex-bronze-subset"
    assert job_apply is False
    pod_spec = job["spec"]["template"]["spec"]
    assert pod_spec["automountServiceAccountToken"] is False
    container = pod_spec["containers"][0]
    assert container["name"] == "ingestion"
    assert container["args"] == ["ingest", "/opt/skl/subset/subset.json"]


def test_submit_rejects_invalid_job_name_and_missing_manifest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid Kubernetes names and ingest calls without --locked-manifest fail fast."""
    submit = _load_submit_module()
    monkeypatch.setattr("sys.argv", ["submit.py", "UPPERCASE_BAD", "publish-fixture"])
    with pytest.raises(SystemExit):
        submit.main()

    monkeypatch.setattr("sys.argv", ["submit.py", "openalex-bronze", "ingest"])
    with pytest.raises(SystemExit):
        submit.main()


def test_submit_gold_mounts_discovered_sql(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A new Gold query reaches the driver without rebuilding the Spark image."""
    submit = _load_submit_module()
    query = "SELECT count(*) AS works FROM silver_works"
    (tmp_path / "90_work_count.sql").write_text(query, encoding="utf-8")
    submitted: list[dict[str, Any]] = []
    monkeypatch.setattr(submit, "_submit", lambda doc, apply=False: submitted.append(doc))
    monkeypatch.setattr(
        "sys.argv",
        ["submit.py", "--gold-sql-dir", str(tmp_path), "gold-test", "gold", "dataset", "gold-test"],
    )
    submit.main()

    configmap, job = submitted
    assert configmap["immutable"]
    assert configmap["data"] == {"90_work_count.sql": query}
    pod = job["spec"]["template"]["spec"]
    assert pod["volumes"][0]["configMap"]["name"] == "gold-test-sql"
    driver = pod["containers"][0]
    assert driver["volumeMounts"][0]["readOnly"] is True
    assert driver["args"][-2:] == ["--gold-sql-root", "/opt/skl/gold-sql"]
