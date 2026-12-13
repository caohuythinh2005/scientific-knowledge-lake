"""Run Spark join, skew, scale, partitioning, and executor-recovery experiments."""

import re
from contextlib import nullcontext
from time import perf_counter
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf
from pyspark.sql.window import Window

from skl.analytics.research_metrics import INSTITUTIONAL_INPUTS, institution_join, work_institutions
from skl.benchmarks.fault import ExecutorFault
from skl.config import Settings
from skl.ingestion.openalex_downloader import LockedSubset
from skl.utils.artifacts import Artifacts
from skl.utils.spark_metrics import measured_session
from skl.utils.tables import identifier, pin_tables, read_pinned

VARIANTS = {
    "join_strategy": ("sort_merge", "broadcast", "repartition"),
    "scale_out": ("sort_merge",),
    "skew_mitigation": ("sort_merge", "aqe", "salted"),
    "skew_peers": ("sort_merge", "aqe", "aqe_raw", "salted", "salted_hot", "broadcast_hot"),
    "partitioning": ("year", "year_bucket"),
    "fault_tolerance": ("baseline", "executor_loss"),
    "citation_join": ("sort_merge", "shuffle_hash", "broadcast"),
}
# salted_hot and broadcast_hot treat the keys holding at least this share of the join rows apart.
HOT_KEY_SHARE = 0.01
CITATION_INPUTS = ("works", "work_citations")
CITATION_KEYS = ("citing_topic_id", "cited_topic_id")


def _inputs(inputs: dict[str, DataFrame]) -> tuple[DataFrame, DataFrame, DataFrame]:
    return (
        inputs["works"].select("work_id", "publication_year", "cited_by_count"),
        work_institutions(inputs),
        inputs["institutions"].select("institution_id", "country_code"),
    )


def _join(
    inputs: dict[str, DataFrame], variant: str, partitions: int, salt_buckets: int = 16
) -> DataFrame:
    works, links, institutions = _inputs(inputs)
    if variant == "broadcast":
        return institution_join(
            works.hint("merge"), links.hint("merge"), sf.broadcast(institutions)
        )
    if variant == "repartition":
        attributed = links.repartition(partitions, "work_id").join(
            works.repartition(partitions, "work_id"),
            "work_id",
        )
        return attributed.repartition(partitions, "institution_id").join(
            institutions.repartition(partitions, "institution_id"),
            "institution_id",
        )
    if variant == "salted":
        salts = sf.sequence(sf.lit(0), sf.lit(salt_buckets - 1))
        expanded = institutions.withColumn("salt", sf.explode(salts))
        attributed = links.join(works, "work_id").withColumn(
            "salt",
            sf.pmod(sf.xxhash64("work_id"), sf.lit(salt_buckets)).cast("int"),
        )
        return attributed.join(expanded, ["institution_id", "salt"]).drop("salt")
    return institution_join(works, links, institutions)


def _peer_join(
    inputs: dict[str, DataFrame],
    variant: str,
    peer_sample: int,
    salt_buckets: int = 16,
    hot_share: float = HOT_KEY_SHARE,
) -> DataFrame:
    """Compare every work with a sample of the works from the same institution.

    Both sides carry the institution key, so the cost of a key grows with the square of its rows
    and one dominant institution outweighs all others. AQE can split a skewed partition only when
    both join inputs come straight from a shuffle, so the country is broadcast before the shuffle.
    salted copies the peers of every institution once per salt. The hot variants find the
    institutions holding at least hot_share of the links inside the timed query: salted_hot salts
    only those, and broadcast_hot joins their peers by broadcast so the attributed rows of a hot
    institution stay spread over all tasks, while the other institutions keep the sort-merge join.
    aqe_raw is aqe without shuffle compression (set in run_benchmark).
    """
    works, links, institutions = _inputs(inputs)
    attributed = links.join(works, "work_id").join(sf.broadcast(institutions), "institution_id")
    sample = sf.pmod(sf.xxhash64("work_id"), sf.lit(peer_sample)) == 0
    peers = (
        links.where(sample)
        .join(works.where(sample), "work_id")
        .select("institution_id", sf.col("cited_by_count").alias("peer_citations"))
    )
    if variant in ("salted_hot", "broadcast_hot"):
        counts = links.groupBy("institution_id").count()
        hot = (
            counts.withColumn("total", sf.sum("count").over(Window.partitionBy()))
            .where(sf.col("count") >= sf.col("total") * sf.lit(hot_share))
            .select("institution_id", sf.lit(True).alias("hot"))
        )
        flag = sf.coalesce(sf.col("hot"), sf.lit(False))
        attributed = attributed.join(sf.broadcast(hot), "institution_id", "left")
        peers = peers.join(sf.broadcast(hot), "institution_id", "left")
        attributed, peers = attributed.withColumn("hot", flag), peers.withColumn("hot", flag)
    key = ["institution_id"]
    if variant == "broadcast_hot":
        is_hot = sf.col("hot")
        # One row per hot institution: a hash join probing thousands of rows under one key is
        # slower per pair than expanding a list.
        hot_peers = (
            peers.where(is_hot)
            .groupBy("institution_id")
            .agg(sf.collect_list("peer_citations").alias("peer_list"))
        )
        hot_pairs = (
            attributed.where(is_hot)
            .drop("hot")
            .join(sf.broadcast(hot_peers), key)
            .withColumn("peer_citations", sf.explode("peer_list"))
            .drop("peer_list")
        )
        other_pairs = (
            attributed.where(~is_hot).drop("hot").join(peers.where(~is_hot).drop("hot"), key)
        )
        pairs = hot_pairs.unionByName(other_pairs)
    else:
        if variant in ("salted", "salted_hot"):
            # Seeded apart from the peer sample, whose hash is a multiple of peer_sample.
            salt = sf.pmod(sf.xxhash64("work_id", sf.lit(7)), sf.lit(salt_buckets)).cast("int")
            salts = sf.sequence(sf.lit(0), sf.lit(salt_buckets - 1))
            if variant == "salted_hot":
                salt = sf.when(sf.col("hot"), salt).otherwise(sf.lit(0))
                salts = sf.when(sf.col("hot"), salts).otherwise(sf.array(sf.lit(0)))
            attributed = attributed.withColumn("salt", salt).drop("hot")
            peers = peers.withColumn("salt", sf.explode(salts)).drop("hot")
            key.append("salt")
        pairs = attributed.join(peers, key)
    return pairs.select(
        "publication_year",
        "country_code",
        (sf.col("cited_by_count") > sf.col("peer_citations")).cast("long").alias("cited_by_count"),
    )


def _citation_join(inputs: dict[str, DataFrame], variant: str) -> DataFrame:
    """Join every citation edge to the works table twice, to count citations between topics.

    Both sides hold millions of rows. broadcast copies both works projections to every executor,
    which stops being valid once they outgrow executor or driver memory. shuffle_hash shuffles like
    sort_merge but builds a hash table per partition instead of sorting both sides.
    """
    works = inputs["works"]
    edges = inputs["work_citations"].select("citing_work_id", "cited_work_id")
    citing = works.select(
        sf.col("work_id").alias("citing_work_id"),
        sf.col("primary_topic_id").alias("citing_topic_id"),
    )
    cited = works.select(
        sf.col("work_id").alias("cited_work_id"),
        sf.col("primary_topic_id").alias("cited_topic_id"),
        "cited_by_count",
    )
    if variant == "broadcast":
        citing, cited = sf.broadcast(citing), sf.broadcast(cited)
    elif variant == "shuffle_hash":
        citing, cited = citing.hint("shuffle_hash"), cited.hint("shuffle_hash")
    joined = edges.join(citing, "citing_work_id").join(cited, "cited_work_id")
    return joined.select(*CITATION_KEYS, "cited_by_count")


def _result(
    joined: DataFrame, keys: tuple[str, ...] = ("publication_year", "country_code")
) -> DataFrame:
    grouped = joined.groupBy(*keys).agg(
        sf.count("*").alias("attributed_works"),
        sf.sum("cited_by_count").alias("citation_count"),
    )
    return grouped.agg(
        sf.count("*").alias("output_rows"),
        sf.coalesce(sf.sum("attributed_works"), sf.lit(0)).alias("joined_rows"),
        sf.sum(
            sf.xxhash64(
                *keys,
                "attributed_works",
                "citation_count",
            ).cast("decimal(38,0)")
        )
        .cast("string")
        .alias("checksum"),
    )


def _skew_profile(
    spark: SparkSession,
    prefix: str,
    dataset_id: str,
    evidence: Artifacts,
    inputs: dict[str, DataFrame],
    snapshots: dict[str, int],
) -> None:
    extra = ("work_topics", "work_citations")
    snapshots.update(pin_tables(spark, prefix, extra, dataset_id))
    tables = read_pinned(spark, prefix, {name: snapshots[name] for name in extra})
    authorships = inputs["work_authorships"].select("work_id", "author_id").distinct()
    sources = {
        "author_id": authorships,
        "institution_id": work_institutions(inputs),
        "topic_id": tables["work_topics"],
        "publication_year": inputs["works"],
        # Authors per work: a co-authorship self-join on work_id grows with its square.
        "work_id": authorships,
        # Citations received, the in-degree of the citation graph.
        "cited_work_id": tables["work_citations"],
    }
    for key, frame in sources.items():
        groups = frame.where(sf.col(key).isNotNull()).groupBy(key).count()
        profile = groups.agg(
            sf.count("*").alias("distinct_keys"),
            sf.sum("count").alias("rows"),
            sf.max("count").alias("max_rows_per_key"),
            sf.percentile_approx("count", [0.5, 0.95, 0.99]).alias("key_frequency_percentiles"),
        ).first()
        heavy = groups.orderBy(sf.desc("count"), sf.asc(key)).limit(20).collect()
        evidence.write_json(
            f"skew_{key}.json",
            {
                "distribution": profile.asDict() if profile is not None else {},
                "top_keys": [row.asDict() for row in heavy],
            },
        )


def _layout(
    spark: SparkSession,
    settings: Settings,
    work: DataFrame,
    layout: str,
    run_id: str,
    year: int,
    evidence: Artifacts,
) -> tuple[str, DataFrame]:
    namespace = f"{settings.iceberg_catalog_name}.bench"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    name = identifier(f"works_{layout}_{run_id.replace('-', '_')}")
    table = f"{namespace}.{name}"
    writer = (
        work.writeTo(table)
        .using("iceberg")
        .tableProperty(
            "write.target-file-size-bytes",
            "134217728",
        )
    )
    if layout == "year_bucket":
        writer.partitionedBy(sf.col("publication_year"), sf.bucket(32, "work_id")).createOrReplace()
    else:
        writer.partitionedBy(sf.col("publication_year")).createOrReplace()
    files = spark.table(f"{table}.files").where(sf.col("content") == 0)
    statistics = files.agg(
        sf.count("*").alias("data_files"),
        sf.sum("file_size_in_bytes").alias("data_file_bytes"),
        sf.count(sf.when(sf.col("file_size_in_bytes") < 32 * 1024**2, 1)).alias("small_files"),
        sf.count(sf.when(sf.col("partition.publication_year") == year, 1)).alias("year_data_files"),
        sf.sum(
            sf.when(
                sf.col("partition.publication_year") == year,
                sf.col("file_size_in_bytes"),
            )
        ).alias("year_data_file_bytes"),
    ).first()
    assert statistics is not None
    file_stats = statistics.asDict()
    file_stats["file_pruning_fraction"] = (
        1 - file_stats["year_data_files"] / file_stats["data_files"]
        if file_stats["data_files"]
        else None
    )
    snapshot = (
        spark.table(f"{table}.history")
        .orderBy(
            sf.desc("made_current_at"),
        )
        .select("snapshot_id")
        .first()
    )
    assert snapshot is not None
    file_stats["layout_snapshot_id"] = snapshot.snapshot_id
    evidence.write_json("layout_files.json", file_stats)
    frame = spark.read.option("snapshot-id", str(snapshot.snapshot_id)).table(table)
    return name, frame.where(sf.col("publication_year") == year)


def _trino_probe(
    settings: Settings,
    table: str,
    year: int,
    repetitions: int,
    evidence: Artifacts,
) -> None:
    from trino.dbapi import connect

    catalog = identifier(settings.trino_catalog)
    sql = f"""
        SELECT publication_year, count(*) AS publication_count,
            sum(cited_by_count) AS citation_count
        FROM {catalog}.bench.{table}
        WHERE publication_year = {year}
        GROUP BY publication_year
    """
    result = []
    with (
        connect(
            host=settings.trino_host,
            port=settings.trino_port,
            user=settings.trino_user,
            catalog=catalog,
            schema="bench",
            request_timeout=120,
        ) as connection,
        connection.cursor() as cursor,
    ):
        for _ in range(repetitions):
            start = perf_counter()
            cursor.execute(sql)
            rows = cursor.fetchall()
            result.append(
                {
                    "runtime_seconds": perf_counter() - start,
                    "rows": rows,
                    "query_id": cursor.query_id,
                    "stats": cursor.stats,
                }
            )
        cursor.execute(f"EXPLAIN ANALYZE {sql}")
        evidence.write("trino.plan.txt", "\n".join(row[0] for row in cursor).encode())
    evidence.write_json("trino.json", result)


def run_benchmark(
    settings: Settings,
    subset: LockedSubset,
    run_id: str,
    suite: str,
    variant: str,
    namespace: str,
    partitions: int,
    year: int,
    baseline_id: str | None = None,
    trino_repetitions: int = 0,
    skew_threshold: str = "256m",
    skew_factor: float = 5.0,
    advisory_size: str = "64m",
    salt_buckets: int = 16,
    warmup_runs: int = 0,
    peer_sample: int = 64,
) -> None:
    """Run a single independently reproducible experiment and publish its evidence."""
    if variant not in VARIANTS.get(suite, ()):
        raise ValueError(f"Unsupported benchmark case: {suite}/{variant}")
    if partitions < 2 or not 1000 <= year <= 9999 or trino_repetitions < 0:
        raise ValueError("Invalid benchmark partitions, filter year, or repetition count")
    if variant == "executor_loss" and baseline_id is None:
        raise ValueError("Executor-loss runs require a matching baseline run ID")
    if trino_repetitions and suite != "partitioning":
        raise ValueError("The Trino probe requires the partitioning experiment")
    if skew_factor <= 0 or salt_buckets < 2:
        raise ValueError("Skew mitigation needs a positive factor and at least two salt buckets")
    if warmup_runs < 0 or peer_sample < 1:
        raise ValueError("Warm-up runs cannot be negative and the peer sample must be positive")
    for size in (skew_threshold, advisory_size):
        if not re.fullmatch(r"[1-9][0-9]*[kmg]", size):
            raise ValueError(f"Expected a Spark size such as 512k or 64m: {size}")
    prefix = f"{settings.iceberg_catalog_name}.{identifier(namespace)}"
    evidence = Artifacts(settings, run_id)
    evidence.start()
    evidence.write_json("subset.json", subset.model_dump(mode="json"))
    metadata = {
        "dataset_id": subset.dataset_id,
        "compressed_bytes": subset.total_bytes,
        "suite": suite,
        "variant": variant,
        "silver_namespace": namespace,
        "partitions": partitions,
        "year": year,
        "baseline_id": baseline_id,
        "trino_repetitions": trino_repetitions,
        "warmup_runs": warmup_runs,
    }
    if variant in ("salted", "salted_hot"):
        metadata["salt_buckets"] = salt_buckets
    if variant in ("salted_hot", "broadcast_hot"):
        metadata["hot_key_share"] = HOT_KEY_SHARE
    if suite == "skew_peers":
        metadata["peer_sample"] = peer_sample
    aqe = variant in ("aqe", "aqe_raw")
    config = {
        "spark.dynamicAllocation.enabled": "false",
        "spark.sql.adaptive.enabled": str(aqe).lower(),
        "spark.sql.adaptive.skewJoin.enabled": str(aqe).lower(),
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.join.preferSortMergeJoin": "true",
        "spark.sql.shuffle.partitions": str(partitions),
        "spark.speculation": "false",
        # Wait for every requested executor; the Kubernetes default starts at 80% after 30 s,
        # which would time a scale-out run on fewer executors than it reports.
        "spark.scheduler.minRegisteredResourcesRatio": "1.0",
        "spark.scheduler.maxRegisteredResourcesWaitingTime": "300s",
    }
    if aqe:
        # AQE splits a partition larger than both the threshold and factor x median, into pieces
        # near the advisory size, so a lower threshold needs a lower advisory size to matter.
        config |= {
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": skew_threshold,
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor": str(skew_factor),
            "spark.sql.adaptive.advisoryPartitionSizeInBytes": advisory_size,
        }
    if variant == "aqe_raw":
        # AQE sizes partitions by the bytes the map tasks wrote. Rows of one key compress well, so
        # write them uncompressed to test whether compression hides the skew from AQE.
        config["spark.shuffle.compress"] = "false"
    fault = None
    layout_table = None
    benchmark_result: dict[str, Any] = {}
    with measured_session(settings, run_id, evidence, config) as spark:
        tables = CITATION_INPUTS if suite == "citation_join" else INSTITUTIONAL_INPUTS
        snapshots = pin_tables(spark, prefix, tables, subset.dataset_id)
        inputs = read_pinned(spark, prefix, snapshots)
        if suite == "skew_mitigation":
            _skew_profile(spark, prefix, subset.dataset_id, evidence, inputs, snapshots)
        evidence.write_json("metadata.json", {**metadata, "snapshot_ids": snapshots})
        if suite == "partitioning":
            layout_table, selected = _layout(
                spark, settings, inputs["works"], variant, run_id, year, evidence
            )
            inputs["works"] = selected

        baseline_result = None
        if baseline_id:
            baseline = Artifacts(settings, baseline_id)
            baseline_metadata = baseline.read_json("metadata.json")
            baseline_spark = baseline.read_json("spark.json")
            current_spark = evidence.read_json("spark.json")
            if (
                baseline_metadata["suite"] != "fault_tolerance"
                or baseline_metadata["variant"] != "baseline"
                or any(
                    baseline_metadata[key] != metadata[key]
                    for key in ("dataset_id", "silver_namespace", "partitions")
                )
                or baseline_metadata["snapshot_ids"] != snapshots
                or any(
                    baseline_spark[key] != current_spark[key]
                    for key in ("version", "master", "configuration")
                )
            ):
                raise ValueError(
                    "Fault baseline needs identical inputs and Spark resource settings"
                )
            baseline_result = baseline.read_json("result.json")

        def workload() -> DataFrame:
            if suite == "skew_peers":
                return _result(_peer_join(inputs, variant, peer_sample, salt_buckets))
            if suite == "citation_join":
                return _result(_citation_join(inputs, variant), CITATION_KEYS)
            return _result(_join(inputs, variant, partitions, salt_buckets))

        # New executors spend their first run loading and compiling code. Repeat the query untimed
        # in the same session; a new DataFrame each time keeps Spark from skipping shuffle stages.
        spark.sparkContext.setJobGroup("warmup", f"{suite}/{variant}")
        warmup_seconds = []
        frame = workload()
        evidence.plan("initial.plan.txt", frame)
        began = perf_counter()
        try:
            for _ in range(warmup_runs):
                start = perf_counter()
                workload().collect()
                warmup_seconds.append(perf_counter() - start)
            spark.sparkContext.setJobGroup("benchmark", f"{suite}/{variant}")
            if variant == "executor_loss":
                fault = ExecutorFault(spark, settings)
            with fault if fault else nullcontext():
                start = perf_counter()
                row = frame.collect()[0]
                runtime = perf_counter() - start
        except Exception as error:
            # Broadcasting a table larger than memory fails; here the failure is the result.
            if suite != "citation_join" or variant != "broadcast":
                raise
            lines = [line.strip() for line in str(error).splitlines()]
            causes = [line for line in lines if "Exception" in line or "Error" in line]
            evidence.write_json(
                "result.json",
                {
                    "status": "failed",
                    "error": causes[:3] or lines[:3],
                    "failed_after_seconds": perf_counter() - began,
                    "warmup_runtime_seconds": warmup_seconds,
                },
            )
            return
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", "")
        assert row is not None
        benchmark_result = {
            **row.asDict(),
            "runtime_seconds": runtime,
            "joined_rows_per_second": row.joined_rows / runtime,
        }
        if warmup_seconds:
            benchmark_result["warmup_runtime_seconds"] = warmup_seconds
            benchmark_result["cold_runtime_seconds"] = warmup_seconds[0]
        if baseline_result is not None:
            benchmark_result["baseline_match"] = all(
                benchmark_result[key] == baseline_result[key]
                for key in ("output_rows", "joined_rows", "checksum")
            )
            benchmark_result["runtime_delta_seconds"] = runtime - baseline_result["runtime_seconds"]
        evidence.plan("final.plan.txt", frame)
        if fault:
            evidence.write_json("fault.json", fault.result)
    if fault:
        metrics = evidence.read_json("metrics.json")
        removal = next(
            (
                entry
                for entry in metrics["removed_executors"]
                if entry["executor_id"] == fault.result["executor_id"]
            ),
            None,
        )
        if removal is not None:
            benchmark_result["fault_detection_ms"] = (
                removal["time_ms"] - fault.result["delete_requested_unix_ms"]
            )
        if not benchmark_result["baseline_match"] or removal is None:
            evidence.write_json("failed_result.json", benchmark_result)
            raise RuntimeError("Fault run failed to confirm executor loss and output consistency")
    if layout_table and trino_repetitions:
        _trino_probe(settings, layout_table, year, trino_repetitions, evidence)
    evidence.write_json("result.json", benchmark_result)
