"""Check init, apply and gold on a split synthetic cohort, using a throwaway local catalog."""

import argparse
import gzip
import hashlib
import importlib.util
import json
import sys
from pathlib import Path
from tempfile import mkdtemp

from skl.config import Settings
from skl.etl import bronze_to_silver
from skl.ingestion.fixture import generate_fixture
from skl.ingestion.openalex_downloader import LockedSubset, Shard
from skl.jobs.pipeline import run_gold, run_silver
from skl.utils.spark_session import build_spark_session

job_path = Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("incremental", job_path)
assert spec is not None and spec.loader is not None
job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(job)

work = Path(mkdtemp())
full = generate_fixture(work / "source")
records = {
    shard.entity: gzip.decompress((work / "source" / shard.key).read_bytes()).splitlines()
    for shard in full.shards
}
records["authors"].append(json.dumps({"id": "A2", "display_name": "Robin Shah"}).encode())
records["institutions"].append(json.dumps({"id": "I2", "display_name": "South"}).encode())
records["topics"].append(json.dumps({"id": "T2", "display_name": "Networks"}).encode())
records["sources"].append(records["sources"][0])


def part(entity: str, number: int, lines: list[bytes]) -> Shard:
    key = f"data/jsonl/{entity}/updated_date=2025-01-01/part_{number:04}.gz"
    payload = gzip.compress(b"\n".join(lines) + b"\n", mtime=0)
    (work / "bronze" / key).parent.mkdir(parents=True, exist_ok=True)
    (work / "bronze" / key).write_bytes(payload)
    return Shard(
        entity=entity, key=key, size=len(payload), etag=hashlib.sha256(payload).hexdigest()
    )


base_shards, extra_shards = [], []
for entity, lines in records.items():
    first = lines[0::2] if entity == "works" else lines[:1]
    rest = lines[1::2] if entity == "works" else lines[1:]
    base_shards.append(part(entity, 0, first))
    extra_shards.append(part(entity, 1, rest))


def cohort(shards: list[Shard]) -> LockedSubset:
    return LockedSubset(
        source="synthetic",
        source_bucket="fixture",
        snapshot_date=full.snapshot_date,
        manifest_sha256={},
        shards=shards,
    )


base, target = cohort(base_shards), cohort(base_shards + extra_shards)
cohorts = {base.dataset_id: base, target.dataset_id: target}
settings = Settings(
    spark_master="local[2]",
    iceberg_catalog_name="test",
    iceberg_catalog_type="hadoop",
    iceberg_warehouse=(work / "warehouse").as_uri(),
    evidence_uri=str(work / "evidence"),
)
job.fetch_subset = lambda _settings, dataset_id: cohorts[dataset_id]
job._bronze = lambda _settings, spark, subset: bronze_to_silver.read_bronze(
    spark, (work / "bronze").as_uri(), subset
)
job.read_bronze = lambda spark, _base, subset: bronze_to_silver.read_bronze(
    spark, (work / "bronze").as_uri(), subset
)
# Use the image's SQL in the container and the checkout's SQL elsewhere.
sql_root = Path("/opt/skl/sql")
if not sql_root.is_dir():
    sql_root = Path(__file__).resolve().parents[2] / "sql"
ddl, gold_sql = sql_root / "ddl", sql_root / "gold"
run_silver(settings, base, "base", "base_full", ddl, work / "bronze")
run_silver(settings, target, "target", "target_full", ddl, work / "bronze")
run_gold(settings, target, "target-gold", "target_full", "target_gold", ddl, gold_sql)

spark = build_spark_session(settings=settings)
options = {"namespace": "incr", "ddl_root": ddl}
results = [
    job.seed(
        spark,
        settings,
        argparse.Namespace(dataset_id=base.dataset_id, expected="base_full", **options),
    )
]
for _ in range(2):  # The second apply checks that replaying a delta changes nothing.
    results.append(
        job.apply_delta(
            spark,
            settings,
            argparse.Namespace(
                base_dataset_id=base.dataset_id,
                dataset_id=target.dataset_id,
                expected="target_full",
                **options,
            ),
        )
    )
results.append(
    job.recompute_gold(
        spark,
        settings,
        argparse.Namespace(
            dataset_id=target.dataset_id,
            silver="incr",
            namespace="incr_gold",
            expected="target_gold",
            gold_sql_root=gold_sql,
        ),
    )
)
print("SELFTEST gold", results[-1]["gold_tables"])
rows = {name: value["incremental"]["rows"] for name, value in results[-2]["comparison"].items()}
print("SELFTEST", [r["all_match"] for r in results], rows)
for result in results[1:-1]:
    print("SELFTEST time_travel", result["time_travel_ok"])
    print("SELFTEST added", {n: m.get("added-records", 0) for n, m in result["merges"].items()})
assert all(r["all_match"] for r in results)
