# Executor Loss and Recovery

## Run on the OpenAlex cohorts

Terminate one executor during the expensive institution join (`works` ⋈ `work_authorships` ⋈
`institutions`, sort-merge with broadcast disabled) on real cohorts and document the recovery:

```bash
./scripts/providers/gcp/run-fault-tolerance.sh all --dry-run      # check Silver, print the Jobs
./scripts/providers/gcp/run-fault-tolerance.sh all                # 3 trials per cohort
./scripts/providers/gcp/run-fault-tolerance.sh 39gb --trials 5 --executors 3
python3 experiments/fault_tolerance/summarize.py                  # results/openalex-summary.md
```

Each trial submits a baseline Job and then an `executor_loss` Job with the same pinned Silver
snapshots, Spark resources (`--executors`, default 2; `--partitions`, default 200) and warm-up
(`--warmup-runs`, default 2, so JVM start-up is not timed). The loss Job refuses a baseline with
other inputs or settings, deletes one executor pod with no grace period while a timed shuffle
stage is reading, and fails unless the driver reports the executor removal and the output rows,
joined rows and checksum equal the baseline. Silver is read, never written.

Recovery is only measurable on an otherwise idle cluster. Before each submission the runner waits
until no other Job has been active for `--idle-seconds` (default 180 s, which covers the gap
between two Jobs of another sequential runner); `--no-wait` fails instead. Job names are
`<prefix>-<cohort>-<trial>-base|loss`. Rerun with the same `--prefix` and settings to resume:
completed Jobs are kept, a running Job is awaited, and a failed Job stops the run.

The runner copies each run's `metadata`, `result`, `spark`, `metrics` and `fault` documents from
the evidence bucket and reduces them with `experiments/fault_tolerance/evidence.py` into
`results/openalex/<cohort>/<run>.json`: inputs and snapshot IDs, executor resources, the timed
join result, the killed executor, task and stage, the delay to the driver's executor-removed event
(detection) and to the next executor registration (replacement), and the failed and retried tasks,
resubmitted stages, failure reasons and shuffle bytes of the timed query. `--fetch-only --prefix P`
copies the evidence of completed runs again. `summarize.py` pairs each loss run with its baseline
and reports runtime overhead, recovery delays, repeated work and output equality per trial and as
medians per cohort.

## Manual submission

Use a substantial OpenAlex cohort and at least two executors. First run the baseline and wait
for it to complete. Keep its Iceberg inputs and Spark resource configuration for the fault
trial.

```bash
python scripts/kubernetes/submit.py fault-base-01 benchmark fault_tolerance baseline \
  "$dataset" fault-base-01
kubectl -n skl-platform wait --for=condition=complete job/fault-base-01 --timeout=90m
python scripts/kubernetes/submit.py fault-loss-01 benchmark fault_tolerance executor_loss \
  "$dataset" fault-loss-01 --baseline-id fault-base-01
```

The driver consults its Spark UI during the timed benchmark. Once an active benchmark stage has
reported shuffle reads, the driver deletes a pod that is executing a running task and belongs
to the same Spark application. The artifact records the target task, stage, executor and
deletion timestamp. The run verifies that Spark reported the executor loss and that output
count and checksum match the baseline. A run with no qualifying active shuffle fails the
injection check. Use `metrics.json` to compare failed task attempts, stage retries, shuffle I/O,
and recovery time across repeated trials.
