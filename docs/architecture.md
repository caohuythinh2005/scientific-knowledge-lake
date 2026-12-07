# System Architecture

## Data and execution flow

```mermaid
flowchart LR
    OA["Public OpenAlex S3 snapshot"] --> ING["Metadata lock and ingestion Job"]
    ING --> BRONZE["MinIO Bronze objects"]
    BRONZE --> SILVER["Spark normalization on Kubernetes"]
    SILVER --> ICE["Iceberg Silver tables"]
    ICE --> GOLD["Spark joins and graph analytics"]
    GOLD --> MART["Iceberg Gold tables"]
    MART --> TRINO["Trino coordinator and workers"]
    TRINO --> SUPERSET["Superset dashboard"]
    SILVER --> EVIDENCE["Plans, snapshots, and execution metrics"]
    GOLD --> EVIDENCE
```

## Decisions

| Decision | Rationale and evaluation |
| --- | --- |
| Object storage and four MinIO pods | Compute can scale independently of the raw and curated data. Each pod has a persistent volume and a scheduling preference for a distinct node. The PVCs and MinIO erasure configuration determine effective capacity. |
| Iceberg tables | Hidden partitions, snapshot reads, and atomic per-table writes let experiments change layouts and hold inputs constant. The partitioning experiment measures file counts, pruning, shuffle, and query latency. |
| REST catalog with PostgreSQL | Spark and Trino share table registration and snapshot metadata. PostgreSQL stores catalog state on a separate PVC and uses a separate database for Superset metadata. |
| Spark's native Kubernetes scheduler | Job pods host the Spark drivers and Spark allocates executor pods under namespace-scoped RBAC. Explicit requests and limits make scale and fault experiments repeatable. |
| Trino and Superset | Trino runs the interactive SQL separately from Spark batch work. Superset imports versioned dashboard and dataset definitions and queries only through Trino. |

### Publication and failure handling

Bronze ingestion uses conditional object creation and SHA-256 metadata. The cohort manifest is
published after every shard succeeds. Silver reads the exact gzip keys from that manifest.
Full Iceberg overwrites remove stale partitions and attach the dataset ID to the snapshot summary.
Gold and benchmarks verify that each input table's current snapshot belongs to the requested
dataset and then use those snapshot IDs for all reads.

Iceberg commits are atomic at table granularity. Run one publisher per namespace and use
dedicated namespaces for simultaneous cohort preparations. For a failed job, rerun it under
a fresh run ID against the same immutable dataset. The job's evidence completion and Kubernetes
status gate downstream publication. Import the dashboard only after the Gold job reports success.

## Capacity planning

The four default 64 GiB PVCs provide 256 GiB of nominal MinIO disk before erasure parity and
overhead. Measure effective free space after deployment. The selected 39.18 GB is compressed
Bronze input. Budget additional space for Silver and Gold Parquet, Iceberg metadata, retained
snapshots, and both experiment layouts. Use larger volumes or a separate benchmark deployment
when multiple bulk cohorts exceed free capacity.

The default Spark workload requests two executors with one core and 2 GiB of heap apiece plus
512 MiB of memory overhead. The driver starts with the same core and memory allocation. Spark
writes shuffle and cached projections to executor-local disk. Track filesystem usage and increase
that space before larger multi-cohort runs. The ingestion job buffers one compressed object at a
time and needs ephemeral disk at least as large as the largest locked shard.

The Kubernetes manifests use internal ClusterIP services. The walkthrough connects to Trino and
Superset through port forwarding. Measure full-scale performance on a cluster whose worker,
storage, and network configuration can be recorded and kept constant across comparable runs.

## Implementation references

- [OpenAlex snapshot layout and manifest format](https://help.openalex.org/access/snapshot/)
- [Spark 3.5 Kubernetes driver and executor model](https://spark.apache.org/docs/3.5.5/running-on-kubernetes.html)
- [Trino 476 native S3 connector configuration](https://raw.githubusercontent.com/trinodb/trino/476/docs/src/main/sphinx/object-storage/file-system-s3.md)
- [Iceberg REST server image source](https://github.com/databricks/iceberg-rest-image)
- [MinIO Community Edition source release](https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z)
