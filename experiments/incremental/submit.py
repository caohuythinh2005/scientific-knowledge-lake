"""Submit an incremental Silver step, mounting the job source so no image rebuild is needed.

Usage: SKL_SPARK_IMAGE=... python experiments/incremental/submit.py <job-name> \
           init|apply <dataset_id> <run_id> --expected silver_20gb [...]
"""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("submit", ROOT / "scripts/kubernetes/submit.py")
assert spec is not None and spec.loader is not None
platform = importlib.util.module_from_spec(spec)
spec.loader.exec_module(platform)


def main() -> None:
    """Build the platform's Spark Job and point it at the mounted source file."""
    name, *arguments = sys.argv[1:]
    documents: list[dict] = []
    platform._submit = lambda document, apply=False: documents.append(document)
    sys.argv = ["submit.py", name, "silver", *arguments]
    platform.main()
    job = documents[0]
    pod = job["spec"]["template"]["spec"]
    container = pod["containers"][0]
    container["command"][2] = container["command"][2].replace(
        "/opt/skl/spark_entry.py", "/opt/skl/job/incremental.py"
    )
    container["args"] = arguments
    container["volumeMounts"].append(
        {"name": "job-source", "mountPath": "/opt/skl/job", "readOnly": True}
    )
    pod["volumes"].append({"name": "job-source", "configMap": {"name": f"{name}-source"}})
    source = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": f"{name}-source"},
        "data": {"incremental.py": (ROOT / "src/skl/jobs/incremental.py").read_text()},
    }
    for document in (source, job):
        subprocess.run(
            ["kubectl", "-n", platform.NAMESPACE, "create", "-f", "-"],
            input=json.dumps(document),
            text=True,
            check=True,
            env=os.environ,
        )


if __name__ == "__main__":
    main()
