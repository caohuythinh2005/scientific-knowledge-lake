# Executor Loss and Recovery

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
