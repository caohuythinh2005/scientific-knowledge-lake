"""Run the real-data pilot on a local Spark master and retain the Iceberg evidence."""

import argparse
from pathlib import Path

from skl.benchmarks.workloads import run_benchmark
from skl.config import Settings
from skl.ingestion.openalex_downloader import LockedSubset
from skl.jobs.pipeline import run_gold, run_silver


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--stage", choices=("silver", "gold", "bench"), required=True)
    args = parser.parse_args()
    subset = LockedSubset.model_validate_json((args.raw / "manifest.json").read_bytes())
    settings = Settings(
        spark_master="local[2]",
        iceberg_catalog_type="hadoop",
        iceberg_warehouse=(args.output / "warehouse").resolve().as_uri(),
        evidence_uri=str((args.output / "evidence").resolve()),
    )
    if args.stage == "silver":
        run_silver(settings, subset, "pilot-silver", "silver", Path("sql/ddl"), args.raw)
    elif args.stage == "gold":
        run_gold(settings, subset, "pilot-gold", "silver", "gold", Path("sql/ddl"))
    else:
        for suite, variants in [
            ("join_strategy", ["sort_merge", "broadcast", "repartition"]),
            ("skew_mitigation", ["sort_merge", "aqe", "salted"]),
            ("partitioning", ["year", "year_bucket"]),
        ]:
            for trial in range(4):
                for index in range(len(variants)):
                    variant = variants[(index + trial) % len(variants)]
                    run = f"{suite}-{variant}-{trial}".replace("_", "-")
                    run_benchmark(settings, subset, run, suite, variant, "silver", 12, 2023)


if __name__ == "__main__":
    main()
