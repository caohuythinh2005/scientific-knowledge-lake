"""Plan and ingest byte-budgeted, immutable OpenAlex snapshot subsets."""

import hashlib
import json
import tempfile
from contextlib import closing
from datetime import date
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Literal

import boto3
import structlog
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import BaseModel, PositiveInt, field_validator, model_validator

from skl.config import Settings

Entity = Literal["works", "authors", "institutions", "topics", "sources"]
ENTITIES: tuple[Entity, ...] = ("works", "authors", "institutions", "topics", "sources")
MAX_OBJECT_BYTES = 5_000_000_000
log = structlog.get_logger()


def json_bytes(value: Any) -> bytes:
    """Serialize JSON deterministically for dataset identity and portable artifacts."""
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


class SubsetSpec(BaseModel):
    """Selection recipe. Resolving it reads upstream metadata only."""

    version: Literal[1]
    source_prefix: Literal["data/jsonl", "legacy-data", "data"]
    seed: str
    target_bytes: PositiveInt
    min_bytes: PositiveInt
    max_bytes: PositiveInt
    entity_weights: dict[str, PositiveInt]
    snapshot_date: date | None = None

    @model_validator(mode="after")
    def validate_budget(self) -> "SubsetSpec":
        """Require each entity and a sensible benchmark or production budget."""
        if not self.min_bytes <= self.target_bytes <= self.max_bytes <= 60_000_000_000:
            raise ValueError("Expected 0 < min_bytes <= target_bytes <= max_bytes <= 60 GB")
        if set(self.entity_weights) != set(ENTITIES):
            raise ValueError("Weights must cover exactly the five supported entities")
        return self


class Shard(BaseModel):
    """A selected upstream object or an equivalent synthetic gzip file."""

    entity: Entity
    key: str
    size: PositiveInt
    etag: str

    @model_validator(mode="after")
    def validate_key(self) -> "Shard":
        """Keep selected keys inside the entity data directory."""
        parts = self.key.split("/")
        if (
            len(parts) < 3
            or parts[-3] != self.entity
            or not parts[-2].startswith("updated_date=")
            or not parts[-1].startswith("part_")
            or not parts[-1].endswith(".gz")
            or any(not part or part in {".", ".."} for part in parts)
            or self.size > MAX_OBJECT_BYTES
            or not self.etag
        ):
            raise ValueError(f"Invalid shard: {self.key}")
        return self


class LockedSubset(BaseModel):
    """An exact snapshot cohort with candidate-manifest hashes and object identities."""

    version: Literal[1] = 1
    source: Literal["openalex", "synthetic"] = "openalex"
    source_bucket: str
    snapshot_date: date
    manifest_sha256: dict[str, str]
    recipe: SubsetSpec | None = None
    shards: list[Shard]

    @field_validator("shards")
    @classmethod
    def validate_shards(cls, shards: list[Shard]) -> list[Shard]:
        """Require unique objects and a nonempty sample for every entity."""
        if {shard.entity for shard in shards} != set(ENTITIES):
            raise ValueError("Each supported entity needs at least one shard")
        if len({shard.key for shard in shards}) != len(shards):
            raise ValueError("Duplicate object key")
        if sum(shard.size for shard in shards) > 60_000_000_000:
            raise ValueError("The locked subset exceeds 60 GB")
        return sorted(shards, key=lambda shard: shard.key)

    @model_validator(mode="after")
    def validate_recipe(self) -> "LockedSubset":
        """Bind real cohorts to their selection recipe and upstream release metadata."""
        if self.source == "openalex":
            if self.recipe is None or set(self.manifest_sha256) != set(ENTITIES):
                raise ValueError("OpenAlex cohorts require a recipe and upstream manifest hashes")
            if not self.recipe.min_bytes <= self.total_bytes <= self.recipe.max_bytes:
                raise ValueError("Locked cohort is outside the recipe budget")
            if self.recipe.snapshot_date not in (None, self.snapshot_date):
                raise ValueError("Locked cohort differs from the requested release")
            if any(
                not shard.key.startswith(f"{self.recipe.source_prefix}/{shard.entity}/")
                for shard in self.shards
            ):
                raise ValueError("Locked object key falls outside the configured source prefix")
        return self

    @property
    def total_bytes(self) -> int:
        """Compressed byte size of the selected payload."""
        return sum(shard.size for shard in self.shards)

    @property
    def dataset_id(self) -> str:
        """Content-derived Bronze prefix that isolates each cohort."""
        digest = hashlib.sha256(json_bytes(self.model_dump(mode="json"))).hexdigest()[:24]
        return f"{self.source}-{self.snapshot_date}-{digest}"

    def archive_key(self, shard: Shard) -> str:
        """Return the immutable Bronze key for a selected shard."""
        return f"{self.dataset_id}/{shard.key}"


def object_store(settings: Settings) -> Any:
    """Create an S3-compatible client for platform storage."""
    if not settings.s3_access_key or not settings.s3_secret_key:
        raise ValueError("Set SKL_S3_ACCESS_KEY and SKL_S3_SECRET_KEY for object storage")
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        region_name=settings.s3_region,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def _public_store(settings: Settings) -> Any:
    return boto3.client(
        "s3",
        region_name=settings.openalex_region,
        config=Config(
            signature_version=UNSIGNED,
            retries={"mode": "standard"},
        ),
    )


def _read_response(response: Any) -> bytes:
    with closing(response["Body"]) as body:
        result: bytes = body.read()
        return result


def select_shards(candidates: dict[str, list[Shard]], spec: SubsetSpec) -> list[Shard]:
    """Take stable SHA-256-ranked shard prefixes using each entity's byte allocation."""
    selected = []
    total_weight = sum(spec.entity_weights.values())
    for entity in ENTITIES:
        budget = spec.target_bytes * spec.entity_weights[entity] // total_weight
        ranked = sorted(
            candidates[entity],
            key=lambda shard: hashlib.sha256(f"{spec.seed}/{shard.key}".encode()).hexdigest(),
        )
        used = 0
        for shard in ranked:
            if used and used + shard.size > budget:
                break
            selected.append(shard)
            used += shard.size
    return selected


def resolve_subset(settings: Settings, spec: SubsetSpec) -> LockedSubset:
    """Resolve public manifest metadata and HEAD only the chosen data objects."""
    client = _public_store(settings)
    bucket = settings.openalex_snapshot_bucket
    candidates: dict[str, list[Shard]] = {}
    manifest_sha256: dict[str, str] = {}
    manifest_etags = {}
    declared_dates = set()
    for entity in ENTITIES:
        key = f"{spec.source_prefix}/{entity}/manifest.json"
        response = client.get_object(Bucket=bucket, Key=key)
        data = _read_response(response)
        manifest = json.loads(data)
        manifest_sha256[entity] = hashlib.sha256(data).hexdigest()
        manifest_etags[key] = response["ETag"]
        raw_date = manifest.get("date")
        if raw_date:
            declared_dates.add(date.fromisoformat(raw_date))
        elif manifest.get("meta", {}).get("updated_date"):
            declared_dates.add(date.fromisoformat(manifest["meta"]["updated_date"][:10]))
        entries: dict[str, int | None] = {}
        prefix = f"s3://{bucket}/{spec.source_prefix}/{entity}/"
        for entry in manifest["files"] if "files" in manifest else manifest["entries"]:
            url = entry["url"]
            if not url.startswith(prefix):
                raise ValueError(f"Unexpected upstream manifest path: {url}")
            object_key = url.removeprefix(f"s3://{bucket}/")
            size = entry.get("meta", {}).get("content_length")
            if size is None:
                size = entry.get("content_length")
            entries[object_key] = size
        if any(size is None for size in entries.values()):
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix.split("/", 3)[3]):
                for item in page.get("Contents", ()):
                    if item["Key"] in entries and entries[item["Key"]] is None:
                        entries[item["Key"]] = item["Size"]
        if any(size is None for size in entries.values()):
            raise ValueError(f"Could not determine all {entity} shard sizes")
        candidates[entity] = [
            Shard(entity=entity, key=key, size=size, etag="unresolved")
            for key, size in entries.items()
            if size is not None and 0 < size <= MAX_OBJECT_BYTES
        ]

    if len(declared_dates) != 1:
        raise ValueError(f"Expected one upstream release date, found {sorted(declared_dates)}")
    release = declared_dates.pop()
    if spec.snapshot_date and release != spec.snapshot_date:
        raise ValueError(f"Expected release {spec.snapshot_date}, found {release}")

    selected = select_shards(candidates, spec)
    for shard in selected:
        head = client.head_object(Bucket=bucket, Key=shard.key)
        if head["ContentLength"] != shard.size:
            raise ValueError(f"Upstream object changed during planning: {shard.key}")
        shard.etag = head["ETag"]
    for key, etag in manifest_etags.items():
        client.head_object(Bucket=bucket, Key=key, IfMatch=etag)
    return LockedSubset(
        source_bucket=bucket,
        snapshot_date=release,
        manifest_sha256=manifest_sha256,
        recipe=spec,
        shards=selected,
    )


def put_immutable(
    client: Any,
    bucket: str,
    key: str,
    body: BinaryIO,
    size: int,
    metadata: dict[str, str],
) -> None:
    """Create an object atomically or verify the existing object's recorded identity."""
    try:
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentLength=size,
            Metadata=metadata,
            IfNoneMatch="*",
        )
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] not in {409, 412}:
            raise
        existing = client.head_object(Bucket=bucket, Key=key)
        if existing["ContentLength"] != size or dict(existing["Metadata"]) != metadata:
            raise ValueError(
                f"Immutable object conflicts with the requested content: {key}"
            ) from error


def _already_archived(
    client: Any,
    bucket: str,
    key: str,
    shard: Shard,
    source: str,
) -> bool:
    try:
        existing = client.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return False
        raise
    metadata = existing["Metadata"]
    checksum = metadata.get("sha256", "")
    if (
        existing["ContentLength"] != shard.size
        or metadata.get("source-etag") != shard.etag.strip('"')
        or len(checksum) != 64
        or (source == "synthetic" and checksum != shard.etag)
    ):
        raise ValueError(f"Immutable object conflicts with the requested shard: {key}")
    return True


def ingest_subset(settings: Settings, subset: LockedSubset, local_root: Path | None = None) -> None:
    """Copy only pinned objects and publish the ready manifest after all copies succeed."""
    from io import BytesIO

    if subset.source == "synthetic" and local_root is None:
        raise ValueError("Synthetic ingestion requires the fixture directory")
    if subset.source == "openalex" and (
        local_root is not None or subset.source_bucket != settings.openalex_snapshot_bucket
    ):
        raise ValueError("OpenAlex ingestion requires the configured source bucket")

    dest = object_store(settings)
    src = _public_store(settings) if local_root is None else None
    bucket = settings.s3_bucket_raw
    for shard in subset.shards:
        key = subset.archive_key(shard)
        if _already_archived(dest, bucket, key, shard, subset.source):
            continue
        if local_root is None:
            assert src is not None
            stream = src.get_object(
                Bucket=subset.source_bucket,
                Key=shard.key,
                IfMatch=shard.etag,
            )["Body"]
        else:
            stream = (local_root / PurePosixPath(shard.key)).open("rb")
        with closing(stream) as incoming, tempfile.TemporaryFile() as staged:
            digest = hashlib.sha256()
            size = 0
            while chunk := incoming.read(8 * 1024 * 1024):
                size += len(chunk)
                if size > shard.size:
                    raise ValueError(f"Byte length mismatch: {shard.key}")
                digest.update(chunk)
                staged.write(chunk)
            if size != shard.size:
                raise ValueError(f"Byte length mismatch: {shard.key}")
            sha256 = digest.hexdigest()
            if local_root is not None and shard.etag != sha256:
                raise ValueError(f"Fixture checksum mismatch: {shard.key}")
            staged.seek(0)
            put_immutable(
                dest,
                bucket,
                key,
                staged,
                size,
                {
                    "source-etag": shard.etag.strip('"'),
                    "sha256": sha256,
                },
            )
        log.info("bronze_object_ready", dataset_id=subset.dataset_id, key=key, size=size)
    payload = json_bytes(subset.model_dump(mode="json"))
    put_immutable(
        dest,
        bucket,
        f"{subset.dataset_id}/manifest.json",
        BytesIO(payload),
        len(payload),
        {"sha256": hashlib.sha256(payload).hexdigest()},
    )


def fetch_subset(settings: Settings, dataset_id: str) -> LockedSubset:
    """Load the Bronze completion manifest and verify its content-derived name."""
    if not dataset_id.startswith(("openalex-", "synthetic-")) or "/" in dataset_id:
        raise ValueError("Invalid dataset ID")
    response = object_store(settings).get_object(
        Bucket=settings.s3_bucket_raw,
        Key=f"{dataset_id}/manifest.json",
    )
    subset = LockedSubset.model_validate_json(_read_response(response))
    if subset.dataset_id != dataset_id:
        raise ValueError("Bronze manifest identity mismatch")
    return subset
