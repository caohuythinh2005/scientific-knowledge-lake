"""Persist Spark execution plans and evidence locally or in platform storage."""

import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from shutil import copyfile
from typing import Any
from urllib.parse import urlparse

from pyspark.sql import DataFrame

from skl.config import Settings
from skl.ingestion.openalex_downloader import json_bytes, object_store


class Artifacts:
    """A run-specific directory or S3 prefix."""

    def __init__(self, settings: Settings, run_id: str) -> None:
        uri = urlparse(settings.evidence_uri)
        if not run_id.isascii() or not run_id.replace("-", "_").isidentifier():
            raise ValueError("Invalid run ID")
        if uri.scheme == "s3":
            self.client = object_store(settings)
            self.bucket = uri.netloc
            self.prefix = f"{uri.path.lstrip('/').rstrip('/')}/{run_id}".lstrip("/")
            self.path = None
        elif uri.scheme in {"", "file"}:
            self.path = Path(uri.path) / run_id
        else:
            raise ValueError(f"Unsupported evidence URI: {settings.evidence_uri}")

    def start(self) -> None:
        """Reserve the run ID once so concurrent or failed runs cannot mix evidence."""
        if self.path is None:
            self.client.put_object(
                Bucket=self.bucket,
                Key=f"{self.prefix}/run-started",
                Body=b"",
                IfNoneMatch="*",
            )
        else:
            self.path.mkdir(parents=True, exist_ok=True)
            (self.path / "run-started").touch(exist_ok=False)

    def write_file(self, name: str, source: Path) -> None:
        """Publish a potentially large artifact without loading it into memory."""
        if self.path is None:
            self.client.upload_file(str(source), self.bucket, f"{self.prefix}/{name}")
        else:
            target = self.path / name
            target.parent.mkdir(parents=True, exist_ok=True)
            copyfile(source, target)

    def write(self, name: str, data: bytes) -> None:
        """Publish a run artifact."""
        if self.path is None:
            self.client.put_object(Bucket=self.bucket, Key=f"{self.prefix}/{name}", Body=data)
        else:
            (self.path / name).write_bytes(data)

    def read_json(self, name: str) -> Any:
        """Read an existing run artifact."""
        if self.path is not None:
            return json.loads((self.path / name).read_bytes())
        response = self.client.get_object(Bucket=self.bucket, Key=f"{self.prefix}/{name}")
        with response["Body"] as body:
            return json.loads(body.read())

    def write_json(self, name: str, value: Any) -> None:
        """Publish deterministic JSON evidence."""
        self.write(name, json_bytes(value))

    def plan(self, name: str, frame: DataFrame) -> None:
        """Capture Spark EXPLAIN FORMATTED for the supplied frame."""
        output = io.StringIO()
        with redirect_stdout(output):
            frame.explain(mode="formatted")
        self.write(name, output.getvalue().encode())
