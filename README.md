# Recurring freeway congestion in Orange County

Which monitored mainline locations experience congestion repeatedly, rather than on one unusually bad day? This project gives Caltrans District 12 planners and operations staff a quality-qualified shortlist for further investigation. It separates recurrence, duration and recorded traffic passages. It does not identify incident causes or estimate investment benefits.

The final run covers **all 1,042 available weekdays in 2022–2025**. The expected calendar has 1,043 weekdays; November 28, 2025 is absent from the source archive and remains in coverage denominators. The source archive contains 766,856,056 rows in 17.66 GB of compressed files. The historical metadata join retains 314,168,311 mainline records. Full-run outputs are in [`examples/final`](examples/final); earlier pilot and single-year folders are historical development evidence.

## Findings

* Imperial1, SR-91 westbound: qualifying episodes on **845 / 877 eligible weekdays (96.4%)**, averaging **220.8 episode minutes** and **4.63 episodes** per eligible weekday.
* Tustin Ranch, I-5 northbound: 829 / 865 days (95.8%). Main 1, I-5 southbound: 894 / 933 (95.8%). Adjacent detectors can reflect the same queue.
* Aliso 3 on SR-73 southbound provides a descriptive contrast: one 75-minute affected day among 847 eligible weekdays. This example was selected after exploration, not used as a confirmatory test.
* Within a fixed cohort of **127 locations qualified in every year**, mean episode minutes increase from **13.01 in 2022 to 18.93 in 2025 (45.5%)**. Locations receive equal weight. This is a descriptive cohort trend, not an estimate for the whole county.
* Coverage matters: **34.1%** of retained records report zero observed lane points. Only **321 locations** pass full-period eligibility; 263 have any qualifying episode. A 30 mph cutoff retains only five of the baseline top ten.

## Cloud pipeline

The pipeline uses explicit bronze, silver and gold layers. Distributed historical processing, scheduled collection, deployment commands and operational checks are documented in [cloud pipeline](docs/cloud_pipeline.md). Five runnable analytical queries and their validation are in [analytical queries](sql/analysis/README.md). Cloud execution evidence is kept in `examples/cloud`; job status must be checked before describing a run as complete.

## Architecture and class tools

```mermaid
flowchart LR
 P[PeMS authenticated daily files] --> B[DuckDB landing, source checks and Parquet]
 M[Dated station metadata] --> S[Spark joins, quality flags and episode windows]
 B --> S
 S --> G[Intervals, episodes, daily and monthly Parquet]
 G --> D[Independent DuckDB SQL, EDA and sensitivity]
 G --> A[MongoDB Atlas monthly profiles and summaries]
 A --> Q[MQL aggregation, indexed lookup and Atlas Search]
 Q --> V[Verified returned query snapshot]
 G --> I[Isolation Forest with earlier training dates]
 V --> U[Streamlit application]
 G --> U
 I --> U
 L[Public Caltrans closure feed] --> F[Atomic snapshot inbox]
 F --> T[Spark Structured Streaming with checkpoint]
 T --> K[Transactional SQLite revisions and current membership]
 K --> U
```

**Spark, DuckDB and MongoDB Atlas** are the three class tools. The committed historical baseline ran locally with two worker threads in about 26 minutes. The cloud execution uses a Dataproc master and two separate worker computers; its completion and runtime are recorded in cloud evidence. DuckDB independently reconstructs episodes from numeric fields. Atlas stores bounded monthly documents, recomputes the ranking using MQL, supports indexed location retrieval and has a verified Search index. Search is not counted as a fourth tool. SQLite is a transactional demonstration sink, and Streamlit is the interface.

The app uses **actual returned Atlas query results saved as a verified snapshot**, with source-run, period, rule, cohort and value checks. It does not require credentials to demonstrate the results, and does not issue a live database query on every page load. Sidebar name filtering is local. The separate Atlas Search command demonstrates the server-side name search.

## Measurement rules

A usable five-minute interval has at least 80% observed lane points, a finite speed from 0 through 100 mph and finite nonnegative flow. A qualifying episode consists of at least three consecutive usable intervals **strictly below 35 mph**. A faster or unusable record, a missing interval or midnight ends an episode. A day needs at least 260 of 288 expected intervals; a location needs eligible days on at least 80% of all expected weekdays in the requested period. Unknown days are not counted as congestion-free.

Recurrence is affected eligible weekdays / eligible weekdays. Mean minutes, episode frequency and passages include zero-episode eligible days. Passages are detector flow during qualifying episodes, not unique travelers. Physical section IDs separate relocations while combining unchanged locations across metadata snapshots. See [data model](docs/data_model.md), [sources](docs/data_sources.md) and [validation](docs/validation.md).

## Run the complete saved demonstration

Use Python 3.11 or 3.12. These steps need no PeMS login or MongoDB credentials. Run from this repository:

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

Open the local address printed by Streamlit. Rankings, daily detail, annual comparisons, model review and quality reports use the complete saved derived results. The closure view displays a timestamped **saved** November 18, 2026 snapshot. Its age advances; it is not described as a continuously running deployment. All 1,093,788 derived calendar station-days are included. Raw text and five-minute Parquet are excluded to keep the repository manageable.

## Rebuild from source

Java 17 or 21 is required for Spark. If using the pinned `jdk4py` dependency:

```bash
export JAVA_HOME="$(python -c 'import jdk4py; print(jdk4py.JAVA_HOME)')"
export PYSPARK_PYTHON="$(which python)"
```

Sign into the [PeMS Data Clearinghouse](https://pems.dot.ca.gov/), choose District 12, Station 5-Minute and weekdays in 2022–2025, and download files serially. Put compressed files in `data/raw` and the dated station metadata in `data/metadata`. See the saved manifest for exact filenames and checksums. Keep working data on local disk outside folders that may offload files to cloud storage. A full rebuild needs substantial extra disk beyond the 17.66 GB compressed inputs; allow at least 50 GB free.

```bash
oc-congestion land --raw-dir data/raw --output artifacts/bronze
oc-congestion batch --bronze-dir artifacts/bronze --metadata-dir data/metadata \
  --config configs/history_2022_2025.json --output artifacts/final
oc-congestion verify --output artifacts/final
python scripts/check_derived_measures.py --output artifacts/final
oc-congestion eda --output artifacts/final
oc-congestion sensitivity --output artifacts/final
oc-congestion model --output artifacts/final
oc-congestion check-model --output artifacts/final
oc-congestion atlas-export --output artifacts/final
```

Each batch run requires an empty output directory. The landing step preserves source audits, checksums and off-date quarantine. Do not remove raw files before validating their audits. The independent interval verification requires the full typed interval outputs, so it cannot be rerun from the small saved demonstration alone.

For your own Atlas free cluster, supply `MONGODB_URI` through the environment, then run:

```bash
oc-congestion atlas-load --output artifacts/final
oc-congestion atlas-search --output artifacts/final --query Imperial
```

Never commit that URI. Loading and query verification are implemented in `src/oc_congestion/atlas.py`; the final project was also loaded and inspected through MongoDB MCP. [`sql`](sql) and the exported `recurrence_pipeline.json` show the actual query logic. The example snapshot records the verified final source run; a new run creates its own identity.

## Actual streaming demonstration

The real public closure feed was consumed in five microbatches, including files arriving during a continuous Spark consumer. The collector enforces a minimum 300-second interval; actual saved poll times are in `live_verification.json`. Gaps can exceed five minutes. The latest snapshot contained 1,029 records; the sink retained 5,171 source revisions. Restarting the same checkpoint added zero duplicate rows and preserved counts.

To collect fresh data, run these in separate terminals (Java and Spark Python configured as above):

```bash
oc-congestion collect --root artifacts/live --polls 5 --interval 300
oc-congestion stream --root artifacts/live --continuous
```

Use `OC_LIVE=artifacts/live` for the dashboard. Without `--continuous`, the stream consumes available files and stops. Restart with the same checkpoint and sink. Do not pair an old sink with a new checkpoint. Source revisions and current full-snapshot membership are distinct, so removed closures disappear from the current view. HTTP failures preserve the last good snapshot. This implements **live closure context**, not the professor's optional live PeMS speed alert. Current 2026 closures cannot explain historical 2022–2025 congestion.

## AI and validation

Isolation Forest trains on 606,965 earlier eligible station-days, then scores 581 rows on December 31, 2025; 46 are review flags. SQL independently matches every model input and training-only baseline. There are no incident labels, accuracy claims or calibrated risk probabilities. Three MCP-assisted descriptive summaries contain 24 checked numeric claims. Codex assisted implementation, analysis and writing; the walkthrough openly uses synthetic narration and real captured application views.

Independent SQL matches all 305,613 episodes, 1,093,788 calendar station-days and all 321 eligible locations. Actual server-side MQL results also match all 321 locations. An indexed Atlas point lookup examined one key and one document. Thirty-two focused tests pass. Detailed evidence, limitations and the rubric map are in [validation](docs/validation.md) and [submission guide](docs/submission_guide.md).

The repository remains private. The student will arrange instructor access. No credentials or paid services are required to run the saved demonstration.
