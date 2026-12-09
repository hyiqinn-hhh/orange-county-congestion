# Recurring freeway congestion in Orange County

**Where should Caltrans District 12 and OCTA planners investigate recurring freeway congestion first?** A single bad day can distort priorities, and an unreliable detector can make a busy location look uncongested. This system ranks monitored mainline sections by how often sustained congestion occurs on adequately observed weekdays, then shows its duration, timing and sensitivity to the measurement rules. Operations staff can also identify reported closure starts near historically monitored sections for a location-specific review.

**[Open the public dashboard](https://pems-dashboard-1084079561709.us-central1.run.app/)** · [Data sources](docs/data_sources.md) · [Architecture and deployment](docs/cloud_pipeline.md) · [Analytical queries](sql/analysis/README.md) · [Validation](docs/validation.md)

The [presentation](presentation/Orange_County_Congestion_Final.pptx) includes speaker notes and six sections: business problem, data sources, EDA, query results and evaluations, architecture, and findings. The [demonstration and submission guide](docs/submission_guide.md) outlines the live demonstration and repository walkthrough for a roughly ten-minute recording.

The public dashboard opens without a Google account or Google Cloud access. It serves the checked historical rankings, analytical query results and current closure context. [Dashboard access and demonstration](docs/dashboard_access.md) explains what to open. Local reproduction uses the repository’s example outputs. [Execution measurements and cost scope](docs/performance.md) distinguish the full Spark batch from bounded query checks.

## Data and scale

The historical analysis uses **all 1,042 available weekdays in 2022–2025** from Caltrans PeMS District 12: **766,856,056 source rows and 17.66 GB of compressed downloads**. There are 1,043 expected weekdays; the unavailable November 28, 2025 stays in coverage denominators. Three dated station metadata snapshots identify freeway, direction, location and physical section. The analytical population is reconciled below; daily and period coverage gates are applied after the interval screen.

| Population | Records |
|---|---:|
| Raw archive, all station types | 766,856,056 |
| Mainline records in the source files | 314,388,496 |
| After source-date audit | 314,323,795 |
| After effective-metadata reconciliation | 314,168,311 |
| After the 80% observed-share and numeric-validity screen | 179,494,835 |

The [reconciled funnel](examples/final/population_funnel.json) accounts for every reduction. The date audit removes 64,701 off-date mainline rows; metadata reconciliation removes 35 unmatched rows and 155,449 observations belonging to a conflicting station version. Screening defines the usable interval population before daily and period eligibility.

The complete available weekday history was transformed in Google Cloud with Spark on **two separate Dataproc worker computers**, producing 305,613 episodes and 1,093,788 section-calendar days. The Spark stage took **1,692.1 seconds (28.2 minutes)**. Both worker hostnames and the application ID are recorded in [`run.json`](examples/final/run.json). The recorded worker hosts and application identify the distributed execution.

A second branch **polls the public Caltrans closure feed every five minutes and processes arriving snapshots with Spark Structured Streaming**. A durable streaming checkpoint and transactional sink support restarts. This actual streaming branch also meets the course's big-data alternative. Newly supplied, authorized PeMS daily files are discovered on the same schedule and processed through a separate Spark stream. Website retrieval of the latest PeMS files is not automated.

## Findings and decisions

![Orange County investigation priorities, with the ten highest-ranked monitored sections and a northern county focus](examples/final/map/priority_map.png)

The map locates the checked shortlist: Imperial1 on westbound SR-91 comes first under the recurrence ordering, followed by Tustin Ranch and Main 1 on I-5. The [ten mapped locations](examples/final/map/priority_locations.csv) retain the original ranking measures and dated station coordinates. County and highway geometry supplies geographic context; it does not change the analysis. [Source identities and map checks](examples/final/map/map_checks.json) accompany the result. Imperial1's highest hourly burden is **10–11 a.m.**, averaging **28.7 episode minutes per eligible weekday** in that hour.

| Finding | Decision supported |
|---|---|
| Imperial1, SR-91 westbound has episodes on **845 / 877 eligible weekdays (96.4%)**, averaging **220.8 episode minutes** per eligible weekday | Put this monitored location on the recurring-congestion investigation shortlist; examine the hourly pattern and adjacent detectors before treating it as an independent bottleneck |
| Tustin Ranch, I-5 northbound: **829 / 865 (95.8%)**; Main 1, I-5 southbound: **894 / 933 (95.8%)** | Compare recurrence with duration rather than choosing a location from a single metric |
| The same **127 locations** qualify in every year; their equal-weight mean rises from **13.01 to 18.93 minutes (45.5%)** | Investigate persistence and change within this observed cohort; the result does not estimate countywide change |
| **34.1%** of matched records report zero observed lane points; only **321 sections** qualify for the period ranking | Treat excluded sections as uncertain and prioritize detector-quality review rather than calling them uncongested |
| Full-history sensitivity: 30 mph retains **five** baseline top-ten locations; 40 mph retains **nine**, while mean section episode minutes increase **64.8%** | Review both rank stability and the magnitude of measured congestion before choosing locations for a field study |
| A dated closure snapshot links **215** mainline closure reports to **215** historical sections within one mile of the reported start; **65** sections pass historical ranking coverage | Use a route-, direction- and distance-matched operations view. Nearby MacArthur SR-55 sections do not pass the historical period gate and retain an unknown recurrence |

These results support screening and further investigation. They do not establish causes, unique traveler counts or the benefits of a road investment. The closure join provides spatial investigation context. The 2026 closure windows do not overlap the 2022–2025 traffic history, so a same-date closure–episode association is not estimated.

## Architecture and layers

Historical processing is operator-triggered by `cloud/run_pipeline.sh`. Each job must finish successfully before publication proceeds. The diagram separates pre-cloud source landing from the two-worker Spark transformation.

```mermaid
flowchart TB
 P["PeMS downloads + dated metadata<br/>Authorized browser access / local machine"]
 B["BRONZE · audited Parquet + source manifests<br/>Private Cloud Storage"]
 S["SILVER · typed intervals + quality flags<br/>Spark / two-worker Dataproc"]
 G["GOLD · episodes + calendar measures + rankings<br/>Spark / Dataproc → Cloud Storage"]
 V["Independent checks + five SQL queries + model<br/>DuckDB / Dataproc driver"]
 A["Section/month documents + MQL verification<br/>Python on driver → MongoDB Atlas"]
 C["Verified tables + gold/current.json<br/>Private Cloud Storage"]
 U["Streamlit dashboard<br/>Public Cloud Run"]
 P -->|"Python source audit; gcloud storage upload before run"| B
 B -->|"Spark read at batch start"| S
 S -->|"Spark episode and aggregation stages"| G
 G -->|"history_job.py; driver checks after Spark succeeds"| V
 V -->|"publish_atlas.py; database load only after checks pass"| A
 A -->|"Publish checked snapshot and pointer after MQL passes"| C
 C -->|"cloud_store.py; bounded download on app load / refresh"| U
```

The live branch has a separate five-minute trigger and persistent state. It supplies current closure context to the historical locations.

```mermaid
flowchart TB
 F["Public Caltrans lane-closure JSON<br/>Caltrans HTTPS endpoint"]
 T["pems-poll.timer → Python collector<br/>Persistent pems-live VM"]
 SS["Spark Structured Streaming · availableNow<br/>pems-live VM"]
 K["SQLite revisions + snapshot membership<br/>Streaming checkpoint / persistent VM disk"]
 C["Latest normalized snapshot + collection status<br/>Private Cloud Storage"]
 U["Live closure–location view<br/>Streamlit / Cloud Run"]
 F -->|"Python HTTPS pull; timer every 300 seconds"| T
 T -->|"Atomic inbox JSONL; process new files in each cycle"| SS
 SS -->|"foreachBatch transactional writes; preserve checkpoint"| K
 K -->|"live_tick.py uploads latest state after successful processing"| C
 C -->|"App reads with 30-second cache; refreshes every 60 seconds"| U
```

Operator-supplied PeMS daily files follow a separate arrival stream on the same VM. The closure feed is collected automatically; the PeMS website is not polled for new traffic files. [Execution details](docs/cloud_pipeline.md) identify each script, trigger, host and output.

| Layer | What it does | Data grain |
|---|---|---|
| **Bronze** | Preserves source fields, file counts/checksums, dated metadata and off-date quarantine | Source file and original station-time records |
| **Silver** | Parses numeric fields, joins effective metadata, establishes physical sections and retains quality flags | Station version × five-minute timestamp |
| **Gold** | Builds qualified episodes, calendar days, monthly section profiles, rankings, EDA and model outputs | Episode, section-day, section-month and analysis period |

**Spark, DuckDB and MongoDB Atlas are the three class platforms.** Spark distributes interval processing and consumes streams. Parquet in Cloud Storage supports partition scans. DuckDB independently checks numeric fields and derived measures on the driver. Atlas serves bounded monthly documents, aggregates rankings using MQL and supports indexed lookup and text search. Streamlit on Cloud Run presents verified outputs; it uses the checked Atlas query result published by the pipeline rather than querying the database on every page load. Each historical cloud run loads and queries Atlas using a database-scoped user and Secret Manager.

## Measurement rules

A usable interval has at least 80% observed lane points, finite speed from 0 through 100 mph and finite nonnegative flow. A qualifying episode has at least three consecutive usable five-minute intervals **strictly below 35 mph**. Faster/unusable observations, missing intervals and midnight break episodes. A day needs at least **260 of 288** usable intervals. A section needs eligible days on at least **80% of all expected weekdays** in the requested period.

Recurrence is affected eligible days / eligible days. Mean minutes, frequency and passages include zero-episode eligible days. Unknown days are not counted as congestion-free. Passages are recorded detector flow, not unique travelers. Physical section identities separate relocations while combining unchanged locations across metadata snapshots. See the [data model](docs/data_model.md).

## Exploratory data analysis

The executed [EDA notebook](notebooks/PeMS_Filtered_EDA.ipynb) profiles all **179,494,835 quality-screened five-minute observations**. It contains fourteen figures, descriptive statistics, missing-value and domain checks, temporal and spatial comparisons, statistical tail review, and conclusions tied to pipeline choices. Interval patterns and coverage-qualified section outputs have separate denominators.

The notebook includes the complete distributed profiling function. Its [CSV/JSON profiles and exported figures](examples/final/filtered_eda) are included, with a source-code hash and cloud execution provenance. Histogram bins and hourly totals also agree with the independent DuckDB profiles. Open the saved notebook directly in GitHub, or install `notebooks/requirements.txt` to regenerate its outputs locally. The notebook contains commands for a full cloud profile rebuild. Its final spatial finding locates the ranked sections using official geographic context. Rebuild the map from the saved results without cloud credentials:

```bash
pip install -r notebooks/requirements.txt
python scripts/build_priority_map.py
```

This writes the map, the ten-location CSV and coordinate/source checks under `examples/final/map`.

## Checked analytical queries

[`sql/analysis`](sql/analysis) contains runnable SQL for investigation priorities, episode boundaries, hourly timing, a fixed annual cohort and ranking robustness. Each query has a saved result, execution plan, SQL hash, parameters, timing and an independent check in [`examples/final/queries`](examples/final/queries). All five historical checks pass. A [sixth SQL query](sql/analysis/06_closure_location_context.sql) joins public closure starts to historical sections, deduplicates revisions and checks great-circle distances independently. Its [saved report](examples/final/closure_context/report.json) includes 0.25-, 0.5- and 1-mile sensitivity and explicitly identifies the nonoverlapping dates. The dashboard's **Analysis queries** tab shows the results and SQL for the recording.

## Run the saved demonstration

Use Python 3.11 or 3.12. No PeMS login, cloud credentials or MongoDB credentials are needed for these saved derived results:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-tested.txt
pip install -e . --no-deps
pytest -q
export OC_RESULTS=examples/final
export OC_LIVE=examples/live
streamlit run app.py --global.developmentMode false
```

The local demo includes all derived historical calendar days and a timestamped saved closure sample. Its age is shown. Use the public dashboard for scheduled cloud collection. Raw text and the large silver interval archive are omitted from the repository.

## Rebuild and run in the cloud

Follow [cloud deployment](docs/cloud_pipeline.md) for the immutable source bundle, private storage, distributed history job, direct Atlas publication, scheduled collection and public dashboard. Source access, resource prerequisites and the distinction between pre-cloud landing and cloud transformation are explicit.

For a local source rebuild, configure Java 17 or 21 and acquire the exact files listed in the source manifest using your own [PeMS access](https://pems.dot.ca.gov/). Allow at least 50 GB of working disk beyond the compressed archive:

```bash
oc-congestion land --raw-dir data/raw --output artifacts/bronze
oc-congestion batch --bronze-dir artifacts/bronze --metadata-dir data/metadata \
  --config configs/history_2022_2025.json --output artifacts/final
oc-congestion verify --output artifacts/final
python scripts/check_derived_measures.py --output artifacts/final
oc-congestion eda --output artifacts/final
oc-congestion sensitivity --output artifacts/final
oc-congestion queries --output artifacts/final
python -m oc_congestion.evidence --output artifacts/final
python -m oc_congestion.closure_context --output artifacts/final --snapshot examples/live/latest.json
oc-congestion model --output artifacts/final
oc-congestion check-model --output artifacts/final
oc-congestion atlas-export --output artifacts/final
```

Batch requires an empty output directory. Supply `MONGODB_URI` privately to `oc-congestion atlas-load --output artifacts/final`; never commit it. Source-level verification and query 2 require silver intervals, which the saved demo excludes.

## AI and correctness

Isolation Forest trains on **606,965 earlier eligible station-days** and scores **581** held-out rows on December 31, 2025; **48** are review flags. Independent SQL matches model features and training-only baselines. The outputs are checked review aids, without incident labels or accuracy claims. Three MCP-assisted descriptive summaries have 24 checked numeric claims.

DuckDB independently matches **305,613 episodes, 1,093,788 calendar days and all 321 eligible sections** with zero mismatches. A fresh server-side Atlas aggregation also matches all 321. Thirty-six focused local tests pass; the saved cloud execution also records 32 passing tests. [Validation](docs/validation.md) explains evidence and limitations; [the demonstration guide](docs/submission_guide.md) connects the business question to the visual findings and repository walkthrough.
