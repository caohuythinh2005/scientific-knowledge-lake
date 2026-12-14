# Results

Measured on GKE (3 × n2-standard-4, 12 vCPU, the project's CPU quota) between December 11 and
14, 2026, on the three nested OpenAlex cohorts. Spark executors have 1 core and 2 GiB of heap;
unless noted, runs use four executors and 32 shuffle partitions and report the median of three
rounds. Within each cohort every variant of a series returned the same row counts and checksum.
The full discussion, plan excerpts and run IDs are in Chapter 5 of the
[report](../../reports/Scientific_Knowledge_Lake_Report.pdf); [Run the
experiments](../guides/run-experiments.md) reproduces each series.

![GKE node and pod topology during the experiments](../../reports/figures/gke-topology.png)

## Silver data profile

Profiled with Trino on December 14, 2026 ([queries and raw results](../../experiments/eda/)).

| Table | 5 GB | 20 GB | 39 GB |
| --- | ---: | ---: | ---: |
| `works` | 2,427,514 | 11,631,825 | 22,707,645 |
| `authors` | 4,533,132 | 13,753,933 | 23,258,837 |
| `institutions` | 83,680 | 142,474 | 143,539 |
| `topics` | 4,516 | 4,516 | 4,516 |
| `sources` | 126,785 | 212,800 | 268,629 |
| `work_authorships` | 6,711,173 | 27,366,473 | 54,883,996 |
| `work_topics` | 6,587,730 | 31,192,146 | 61,641,054 |
| `work_citations` | 178,095 | 2,446,237 | 9,339,227 |

- The cohorts share one profile (year distribution, about 50% open access, just over half
  journal articles), so the smaller cohorts are scaled-down samples of the main one.
- Data quality: years range from 1400 to 2050, 2.2–2.8% of works have no year and about a third
  no DOI; about 40% of authorships carry no institution. No authorship references a missing
  author, institution or work.
- Long tails: three quarters of the works are never cited while one has 109,519 citations; one
  work has 4,097 authors and one author identity 178,958 works.

![Share of works by publication year per cohort](../../reports/figures/eda-years.png)

## Join strategy

Institution join (`work_authorships` ⋈ `works` ⋈ `institutions`):

| Cohort | Sort-merge | Repartition | Broadcast institutions |
| --- | ---: | ---: | ---: |
| 5 GB | 10.4 s | 10.7 s | 10.0 s (−4%) |
| 20 GB | 23.1 s | 21.1 s | 21.2 s (−8%) |
| 39 GB | 35.5 s | 35.5 s | 31.1 s (−12%) |

Citation join (`work_citations` ⋈ `works` ⋈ `works`, both sides large):

| Cohort | Sort-merge | Shuffled hash | Broadcast |
| --- | ---: | ---: | --- |
| 5 GB | 11.3 s | 11.6 s | 18.3 s, executor heap 1,755 MB against 639 MB |
| 20 GB | 23.1 s | 20.5 s (−11%) | fails: broadcast timeout after 435–462 s |
| 39 GB | 37.1 s | 34.0 s (−8%) | fails after 392 s |

Broadcasting is valid only for the small side; explicit repartitioning repeats the exchanges
that sort-merge already performs.

![Median runtimes of join strategies, scale-out and skew mitigation](../../reports/figures/cloud-benchmarks.png)

## Scale-out

| Cohort | 1 executor | 2 executors | 4 executors | Speed-up (4) | Efficiency (4) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5 GB | 21.4 s | 15.2 s | 11.6 s | 1.84 | 46% |
| 20 GB | 66.2 s | 35.4 s | 21.4 s | 3.09 | 77% |
| 39 GB | 123.0 s | 63.7 s | 35.8 s | 3.44 | 86% |

Weak scaling: 20 GB on two executors and 39 GB on four take 35.4 s and 35.8 s.

## Skew

The heaviest institution holds 924,560 links, about 100,000 times the median. On the peer join
keyed by institution:

| Cohort | Sort-merge | AQE | Salted (16 buckets) |
| --- | ---: | ---: | ---: |
| 5 GB | 29.9 s | 29.3 s | 21.1 s (−29%) |
| 20 GB | 39.8 s | 41.1 s | 31.6 s (−21%) |
| 39 GB | 65.1 s | 64.7 s | 58.0 s (−11%) |

AQE left the plan unchanged because compressed shuffle blocks hid the heavy partition; with
`spark.shuffle.compress=false` it split the partition (`SortMergeJoin(skew=true)`) and saved 15%
at 3.2 times the shuffle volume. Four salt buckets already capture the gain.

## Partitioning (5 GB)

| Layout | Data files | Files read for 2023 | Spark join | Trino query on 2023 |
| --- | ---: | ---: | ---: | ---: |
| `year` | 346 | 1 | 37.8 s | 0.19 s |
| `year` + 32 work-ID buckets | 6,603 | 32 | 37.6 s | 0.32 s |

Year partitioning already prunes 99.7% of the files; the buckets multiply the small files by 19
without changing the join. Details: [partitioning-5gb.md](partitioning-5gb.md).

## Fault tolerance

One executor pod deleted while the timed join reads shuffle data (39 GB, two executors):

| Pair | Baseline | With loss | Overhead | Detection | Recovery work |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 | 66.6 s | 169.9 s | +103 s | 29.2 s | 7 failed tasks, 2 stage retries |
| 2 | 66.1 s | 165.9 s | +100 s | 1.2 s | 8 failed tasks, 2 stage retries |
| 3 | 66.1 s | 185.3 s | +119 s | 24.6 s | 6 failed tasks, 3 stage retries |

Every recovered run returned the baseline checksum: the loss costs time, not correctness.

## Stretch goals

| Suite | 5 GB | 20 GB | 39 GB |
| --- | --- | --- | --- |
| PageRank, full citation graph, own implementation | 161 s | 430 s | 883 s |
| PageRank, GraphFrames (GraphX) | 451 s | 555 s | 7,026 s |
| HyperLogLog++ distinct authors, error | −8.1% | +0.9% | −2.3% |
| Bloom filter point lookup, bytes read off → on | 30.3 → 1.9 MB | 64.9 → 5.1 MB | 125.4 → 26.6 MB |
| Partition evolution, files year → bucket spec | 310 → 5,901 | 383 → 7,509 | 425 → 8,084 |
| Incremental `MERGE` against full Silver rebuild | — | 68.6 vs 75.2 min | 145.7 vs 143.9 min |

Per-run records: [`experiments/stretch/results/`](../../experiments/stretch/results/openalex-summary.md).
