# Execution time and scaling decision

Distributed Spark processes the complete available weekday history. DuckDB independently checks bounded gold tables and selected source partitions. This keeps validation and serving smaller than the interval transformation.

## Measured execution

| Execution | Input scope | Rows entering the mainline analysis | Spark batch wall time |
|---|---|---:|---:|
| One machine, Spark `local[2]` | 2022 | 76,901,760 | 725.034 s (12.1 min) |
| Dataproc, two worker hosts | 2022–2025 | 314,168,311 | 1,692.074 s (28.2 min) |

The [local run record](../examples/performance/local_2022_run.json) and [full-history run record](../examples/final/run.json) preserve the measurements. The local count is the saved mainline population. The cloud count follows effective-metadata reconciliation. Input dates, formats, rules and hardware differ, so these runs do not establish a controlled speedup or cost-efficiency ratio. No same-input one-machine full-history benchmark is available.

The cloud run records tasks on both `pems-history-w-0` and `pems-history-w-1`. Its timer covers the Spark batch, including the metadata join, quality flags, silver output and gold transformations. It does not isolate the episode windows or include all acquisition, validation and publication work.

## Episode query and independent check

The [episode-boundary SQL](../sql/analysis/02_episode_boundaries.sql) independently screens source values and uses LAG plus a cumulative boundary count to reconstruct runs. The upstream silver stage joins station IDs to metadata validity dates. Within each station version and day, a gap other than five minutes starts a new run. The aggregation returns start, exclusive end, duration and recorded flow, retaining runs of at least 15 minutes.

The [saved Q2 check](../examples/final/queries/verification.json) took **0.026551 s (26.6 ms)** on the Dataproc driver. It scanned one date partition and selected Imperial1 on January 18, 2022. Every reconstructed episode for that station-day matched Spark. The returned episode spans **09:55–10:10 exclusive**, lasts **15 minutes**, and contains **1,429 recorded vehicle passages**. This audit time is separate from the 28.2-minute full Spark batch. An isolated full-history episode-query runtime was not measured.

## Cost boundary

The [cluster configuration](../cloud/create_cluster.sh) specifies one `n2-standard-4` master and two `e2-standard-4` workers, totaling 12 vCPUs. Google Cloud publishes a Dataproc management fee of **$0.010 per vCPU-hour**, covering master and worker vCPUs. [Official cluster pricing](https://cloud.google.com/products/managed-service-for-apache-spark/pricing), accessed December 9, 2026.

For the measured Spark stage, that component is:

```text
12 vCPUs × $0.010 / vCPU-hour × (1,692.074 / 3,600) hours
= $0.0564025 in estimated Dataproc management fees
```

This is a derived component estimate, not a total job bill. It excludes Compute Engine VMs, disks, Cloud Storage, networking, startup, idle time and other jobs. The saved evidence does not contain an actual per-run total cost. Local hardware and electricity costs were not measured either.

The [machine-readable comparison](../examples/performance/comparison.json) records the timing scopes, assumptions and exclusions. The [public dashboard](https://pems-dashboard-1084079561709.us-central1.run.app/) serves the checked outputs without a sign-in requirement. Current serving uses the existing Free Trial account. These serving costs are separate from the historical stage estimate above. The presentation recording and committed results also provide demonstration evidence.
