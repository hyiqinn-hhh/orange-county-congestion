# Cloud pipeline

Caltrans District 12 and OCTA planners use the historical ranking to select monitored locations for further investigation. Operations staff can identify current closure starts near historical monitored locations, using an explicitly spatial join. The system preserves observation quality and makes the denominator behind each priority visible.

## Deployment and execution evidence

The public [Cloud Run dashboard](https://pems-dashboard-1084079561709.us-central1.run.app/) serves checked gold from private Cloud Storage. Visitors do not need to sign in. Only the PeMS project is linked to the existing Free Trial account. The dashboard uses automatic scaling with zero minimum instances and a maximum of one instance. The small collection VM supplies five-minute closure updates. Spark, DuckDB and MongoDB Atlas each perform a distinct course-platform role. The README contains the architecture map.

| Component | Job and configuration |
|---|---|
| Cloud Storage | Private source audits, bronze Parquet, silver intervals, gold results and current publication pointer |
| Dataproc Spark | Full 2022–2025 available weekday transformation; one `n2-standard-4` master and two `e2-standard-4` workers; two 4-core/6 GB executors |
| DuckDB | Independent numeric-quality/episode reconstruction, eligibility checks, sensitivity and five SQL queries; driver-local, two threads |
| MongoDB Atlas | Free cluster, bounded section/month documents, fresh MQL ranking verification, indexed lookup and text search |
| Persistent collection VM | `e2-medium`; a five-minute timer retrieves closure JSON, discovers authorized PeMS arrivals and runs Spark Structured Streaming |
| Cloud Run | Public Streamlit interface; 0 minimum / 1 maximum instance, 1 CPU and 1 GiB memory; 30-minute request timeout |

Spark job `f3b2fee1660e4e60b5bfb0e7b8b33ac6` completed the full historical run. Application `application_1795402693503_0001` processed input partitions on both worker hosts. The Spark batch stage took 1,692.074 seconds. Fresh Atlas publication job `bd5caa3d7000471693b997ff403fb138` also completed, with zero discrepancies across 321 eligible sections.

## Layers and publication

| Layer | Grain and responsibility | Cloud prefix |
|---|---|---|
| **Bronze** | Original station fields, source-file checksums/counts, dated metadata and off-date quarantine | `bronze/pems`, `bronze/metadata`, `bronze/incoming` |
| **Silver** | Typed five-minute intervals, physical section identity, effective metadata and quality flags | `silver/<run>/traffic_5min`, `silver/incoming` |
| **Gold** | Episodes, calendar days, monthly profiles, rankings, query results, EDA and model reports | `gold/<run>`, `gold/incoming` |

Parquet fits column selection and partition scans. Atlas documents fit bounded section profiles and aggregation queries. SQLite is the transactional streaming sink, and is not counted as a fourth class platform.

The historical bronze was landed from authenticated serial browser downloads and uploaded with all file audits. Raw gzip files remain outside the repository and cloud historical storage. The complete available weekday **silver/gold transformation runs in the cloud**; source landing is explicitly a pre-cloud step. The source inventory records 17.66 GB compressed. The worker-host evidence demonstrates distributed transformation, and actual scheduled Spark streaming supplies the course’s streaming scale criterion.

`cloud/history_job.py` runs Spark, independent verification, EDA, sensitivity, all five analytical queries, Atlas export and the chronological model checks. For this fixed 2022–2025 analysis it also compares all eligible rankings against the committed verified reference. `cloud/publish_atlas.py` then loads the cloud-derived documents, executes actual MQL, validates all returned values and publishes the fresh snapshot. The final `gold/current.json` has both `verified=true` and `atlas_live_verified=true`. Cloud Run reads this private pointer and downloads bounded serving tables. The interface keeps ranking summaries in a small cache. For daily detail, Arrow filters Parquet to the selected physical section and the seven required fields before converting to pandas; at most eight section results are cached. The complete 1,093,788-row calendar stays on disk, while Imperial1’s view returns all 1,043 calendar days with eligibility gaps and zero-episode days preserved. It refreshes cloud context every minute while the app is open, with a thirty-second cache; failures retain the last available results and show a warning.

## Triggers, execution and data movement

The historical path has an explicit operator trigger; the current closure path is scheduled. These are different execution patterns rather than a continuously running historical job.

| Step | Trigger and mover | Execution location | Output |
|---|---|---|---|
| Acquire and land history | Authorized browser downloads, then `oc-congestion land` | Local machine | Audited mainline Parquet, metadata, file manifests and quarantine |
| Upload bronze | `gcloud storage rsync` before the run | Local CLI → private Cloud Storage | Immutable source landing for cloud processing |
| Transform bronze → silver → gold | `run_pipeline.sh` submits `history_job.py`; Spark stage dependencies | Dataproc master and two workers | Typed quality flags, physical sections, episodes and calendar aggregates in Cloud Storage |
| Independently check and analyze | `history_job.py` continues after Spark succeeds | Dataproc driver; DuckDB uses two threads | Reconstructed measures, query results, EDA, sensitivity and model checks |
| Load and verify Atlas | `run_pipeline.sh` submits `publish_atlas.py` after the history job succeeds | Python on Dataproc driver → Atlas | Section/month documents and independently checked MQL rankings |
| Publish checked gold | `publish_atlas.py` only after checks and MQL succeed | Dataproc driver → Cloud Storage | Serving tables and `gold/current.json` |
| Collect closures | `pems-poll.timer`, `OnUnitActiveSec=300s`; `live_tick.py` uses Python HTTPS | Persistent `pems-live` VM | Atomic raw inbox snapshot and collection timestamps |
| Consume arriving closures | Same cycle invokes Spark `availableNow`; `foreachBatch` updates SQLite | Spark on `pems-live`; checkpoint and sink on VM disk | Report revisions and current snapshot membership |
| Publish live context | Python upload after successful stream | `pems-live` → Cloud Storage | Latest normalized snapshot and collection status |
| Serve results | Application load; cloud reads cached 30 seconds and live refresh every 60 seconds while open | Streamlit on Cloud Run | Historical charts, checked queries and spatial closure context |

The README diagrams label these same transfers. Durable streaming checkpoints and the transactional sink must be preserved together. The historical Spark run is reproducible, while its saved job receipt remains evidence for the exact immutable runtime bundle used in that run.

## Reproduce the historical cloud run

Prerequisites: authenticated Google Cloud CLI; a non-upgraded trial project with Dataproc, Compute, Storage, Cloud Build, Artifact Registry, Cloud Run and Secret Manager enabled; the audited bronze and three metadata files; sufficient regional quota; and an Atlas free cluster. The runtime identity is `pems-runtime@<project>.iam.gserviceaccount.com`, with Dataproc worker permission, object access to the dedicated bucket and secret access only to the Atlas URI. The builder identity needs access only to its source bucket, image repository and build logs. See [data sources](data_sources.md) for acquisition and rights.

Run from the repository root. Set the following for your own authorized project:

```bash
export GCP_PROJECT=finalproject-515523
export GCP_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format='value(account)')"
export PEMS_BUCKET=finalproject-515523-pems
export REGION=us-central1
export CLUSTER=pems-history
export PEMS_RUN=history-2022-2025-your-unique-run
export ATLAS_SECRET="projects/$GCP_PROJECT/secrets/pems-atlas-uri/versions/latest"
```

Land and upload the full source archive before creating the temporary compute cluster:

```bash
oc-congestion land --raw-dir data/raw --output artifacts/bronze
gcloud storage rsync --recursive artifacts/bronze "gs://$PEMS_BUCKET/bronze/pems"
gcloud storage rsync --recursive data/metadata "gs://$PEMS_BUCKET/bronze/metadata"
python cloud/package.py --output artifacts/cloud
BUNDLE_SHA=$(python -c 'import json; print(json.load(open("artifacts/cloud/bundle.json"))["sha256"])')
export PEMS_BUNDLE="gs://$PEMS_BUCKET/code/$BUNDLE_SHA/project.zip"
gcloud storage cp artifacts/cloud/project.zip "$PEMS_BUNDLE"
gcloud storage cp cloud/initialize.sh cloud/history_job.py cloud/publish_atlas.py "gs://$PEMS_BUCKET/code/"
bash cloud/create_cluster.sh
```

Allow only the new master computer's external IP in Atlas. Store a URI for a database user restricted to `oc_congestion` in the named secret; never put the URI in a command committed to Git or in a recording. Stop the small collection VM during the history run if the project's total CPU quota requires it. Then:

```bash
bash cloud/run_pipeline.sh
```

This command runs the historical job, publishes and checks Atlas, stops the large cluster, starts the collection VM and enables automatic Cloud Run scaling. Each synchronous job must succeed before the next stage. A unique run prefix avoids replacing an existing analytical run. The reference checks deliberately target the documented 2022–2025 dataset; a different analysis period requires a separately validated reference.

The tested historical runtime bundle is `code/6277de3d23490e951deb9c062e090977846bf921d83462d86767de8e21d9feb0/project.zip` in the project bucket. Its immutable identity distinguishes execution evidence from subsequent documentation or serving-interface edits.

## Deploy collection and serving from the repository

`cloud/vm_startup.sh` installs the bundled project, Java and Python dependencies, copies metadata and configures `pems-poll.timer`. Set instance metadata `pems-bucket` and `pems-bundle` to the private bucket and immutable bundle URI; attach the runtime identity with Cloud Storage access. For the existing VM:

```bash
gcloud compute instances add-metadata pems-live --zone=us-central1-a \
  --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" \
  --metadata="pems-bucket=$PEMS_BUCKET,pems-bundle=$PEMS_BUNDLE" \
  --metadata-from-file=startup-script=cloud/vm_startup.sh
```

The startup script applies at boot. A stopped collector must be started explicitly, and a dashboard paused with manual scaling must be returned to `--scaling=auto` before the demonstration. Preserve `/var/lib/pems`: it contains raw intake, streaming checkpoints, source generations and the transactional sink. A restart must use the same checkpoint and sink together.

Build and deploy the serving interface with the dedicated builder/runtime identities:

```bash
IMAGE="us-central1-docker.pkg.dev/$GCP_PROJECT/pems/dashboard:cloud"
gcloud builds submit --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" \
  --config=cloud/cloudbuild.yaml --substitutions="_IMAGE=$IMAGE" \
  --service-account="projects/$GCP_PROJECT/serviceAccounts/pems-builder@$GCP_PROJECT.iam.gserviceaccount.com" \
  --gcs-source-staging-dir="gs://$GCP_PROJECT-pems-builds/source"
gcloud run deploy pems-dashboard --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" \
  --region="$REGION" --image="$IMAGE" --scaling=auto \
  --service-account="pems-runtime@$GCP_PROJECT.iam.gserviceaccount.com" \
  --set-env-vars="PEMS_BUCKET=$PEMS_BUCKET" --min=0 --max=1 \
  --cpu=1 --memory=1Gi --concurrency=20 --timeout=1800 --allow-unauthenticated
```

Public access applies to the dashboard; source storage, secret and database credentials remain private.

## Scheduled sources and failure handling

The public Caltrans closure endpoint is retrieved every five minutes, normalized and consumed by Spark Structured Streaming. Source revisions are retained separately from full-snapshot membership, so removed closures disappear from the current view. HTTP failures retain the last good snapshot and record failure status. The dashboard joins each successful snapshot to historical section coordinates by route, direction and distance, keeping duplicate report revisions out of pair counts. The UI shows collection age and warns after fifteen minutes.

The Clearinghouse restricts automated website retrieval. An operator can place an authorized daily gzip in `bronze/incoming/raw/`. The timer discovers new objects, audits/lands them and consumes their bronze Parquet through a second Spark stream. This is scheduled processing of supplied PeMS files; it is not automatic latest-speed retrieval. The October 3, 2025 file demonstrates the arrival path with an explicitly historical source date. No-arrival periods are reported.

Unknown metadata and route/direction conflicts are excluded, metadata age is shown, and duplicate keys or DST transition-day arrivals require review. A changed generation of an already landed source fails for review rather than silently replacing it. Recent daily outputs do not claim full-period historical eligibility.

## Operations and trial boundary

Inspect `gold/current.json`, the job states, `cloud_verification.json` and `live/status.json`. On the collection computer, use `systemctl status pems-poll.timer` and `journalctl -u pems-poll.service`. The dashboard and collection VM are running. The historical Dataproc cluster is absent. The collection VM retains its automatic stop at December 12, 2026, 00:30 Central. The current Free Trial expires December 29, 2026. Trial credits fund the deployment, and the account has not been upgraded to paid billing. The commands in this document describe reproduction in a separately authorized project.

The large cluster has a two-hour maximum lifetime and twenty-minute idle deletion and is stopped after publication. Cloud Run has zero minimum instances and one maximum instance. Stored objects and stopped disks still consume trial credit. The billing account must remain **Free trial**: never select Upgrade. Budget alerts are not a spending cap. Check trial state and remaining credit before future cloud operations; do not convert this project to paid billing.


## Execution measurements

The full Spark batch completed in 28.2 minutes with tasks on both worker hosts. The [performance analysis](performance.md) includes the saved local annual run, explains why the two timings are not a controlled speedup benchmark, and separates a Dataproc management-fee estimate from unmeasured total job cost.
