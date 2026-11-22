# PeMS cloud pipeline

The system screens monitored Orange County freeway locations for recurring congestion and adds separate current operational context. Historical analysis covers all available weekdays in 2022–2025. Current closure reports and new PeMS arrivals have their own timestamps and never explain past congestion by assumption.

## Architecture

```mermaid
flowchart LR
  P[Authenticated PeMS downloads] --> B[Bronze: audited source fields and metadata in Cloud Storage]
  B --> S[Distributed Spark on Dataproc]
  S --> SI[Silver: typed five-minute intervals with quality and section identity]
  SI --> G[Gold: episodes, station-days, monthly profiles and rankings]
  SI --> D[DuckDB independent reconstruction]
  G --> D
  D --> V[Verified gold publication]
  V --> A[MongoDB Atlas section documents and checked MQL results]
  V --> W[Cloud Run dashboard]
  A --> W
  C[Caltrans public closure feed] --> T[Five-minute cloud collection timer]
  T --> SS[Spark Structured Streaming and durable checkpoint]
  SS --> L[Current closure snapshot and collection status]
  L --> W
  N[Authorized new PeMS files in incoming raw prefix] --> I[Scheduled landing and source audit]
  I --> PS[Spark Structured Streaming over new bronze files]
  PS --> NG[Recent silver intervals and gold daily episodes]
  NG --> W
```

## Layers and access patterns

| Layer | Grain | Responsibility | Cloud prefix |
|---|---|---|---|
| Bronze | Source file; station × five-minute timestamp | Preserve original station fields, checksums, source counts, metadata, and quarantined off-date rows | `bronze/pems`, `bronze/metadata`, `bronze/incoming` |
| Silver | Station version × five-minute timestamp | Parse numeric fields, join dated metadata, establish physical sections, retain quality flags | `silver/<run>/traffic_5min`, `silver/incoming` |
| Gold | Episode; section-day; section-month; analysis period | Apply eligibility, summarize recurrence/duration, support comparison and serving | `gold/<run>`, `gold/incoming` |

Parquet supports column selection and date-partition scans. Spark performs the full interval transformation on two worker computers. DuckDB reconstructs quality and episodes independently using a bounded-memory disk scan on the driver. Atlas stores bounded monthly section documents and supports aggregation, indexed retrieval and text search. The dashboard serves only a verified gold run. An object at `gold/current.json` points to a run after all checks pass.

Historical bronze files were landed from authenticated serial browser downloads and retain all source-file audits. Their 2022–2025 cloud transformation reads the complete available weekday history. Raw gzip files remain with the source archive/operator; bronze landing is explicitly identified as a pre-cloud ingestion step.

## Reproduce the historical cloud run

Set `GCP_PROJECT`, `PEMS_BUCKET`, and a unique `PEMS_RUN`. Use the active non-upgraded free-trial billing account. Create a private bucket and the dedicated runtime identity, grant Dataproc worker access and bucket object access, then upload `cloud/initialize.sh`, `cloud/history_job.py`, a project ZIP, bronze audits/traffic and dated metadata. `cloud/create_cluster.sh` provisions one master and two workers; `cloud/submit_history.sh` submits the driver.

The cluster has an automatic two-hour maximum lifetime and twenty-minute idle deletion. Run logs include the Spark application ID, executor status and hosts that processed input partitions. Independent checks reconstruct interval quality and episodes, compare all qualified locations, run five analytical queries, and compare the returned Atlas query snapshot against the same source-run identity. The existing Atlas snapshot is a checked server-returned result, not a claim of a fresh database request on every run or page view.

## Scheduled collection and streaming

`cloud/vm_startup.sh` configures a persistent small cloud VM. A systemd timer runs `cloud/live_tick.py` every five minutes. The public Caltrans District 12 closure feed is retrieved, normalized and consumed by Spark Structured Streaming. The persistent checkpoint and transactional SQLite sink survive process restarts. The current snapshot and status are published to the private bucket; the Cloud Run application refreshes them with a thirty-second cache.

Latest PeMS retrieval requires a supported acquisition method. The Clearinghouse page restricts automated website retrieval; this project does not automate its login or scrape its download links. An operator can place an authorized new daily gzip into `bronze/incoming/raw/`. The same timer discovers it, lands/audits it and processes the new Parquet file through Spark Structured Streaming. This is scheduled processing of newly supplied PeMS data, not an implemented automatic PeMS download or a five-minute speed feed. No-arrival periods are reported explicitly.

On the streaming VM, source metadata freshness is reported. Unknown station IDs and route/direction conflicts are excluded; transition-day timestamps require review. The recent daily output does not claim full-period historical eligibility. The VM is configured to stop after the December 11 deadline, at December 12 00:30 Central. Stopped disks and stored objects still consume trial credit.

## Operational checks

Use `gcloud dataproc jobs describe` for the historical job, `cloud_verification.json` for checked publication, and `live/status.json` for scheduled processing. Inspect `systemctl status pems-poll.timer` and `journalctl -u pems-poll.service` on the streaming VM. A failed closure poll preserves the last successful snapshot and records failure status. The UI displays stale snapshot age.

The billing account must remain a free trial: never select Upgrade. Trial credits and expiration, rather than a budget notification, provide the no-paid-billing boundary. Trial status must be rechecked before future deployment work. The full historical cluster is temporary; serving uses at most one Cloud Run instance with zero minimum instances.
