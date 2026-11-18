# Which Orange County freeway sections are congested repeatedly?

This project distinguishes a section with one unusually bad day from one that
returns to congestion across eligible weekdays. Its intended users are Caltrans
District 12 corridor analysts deciding where to investigate recurring operational
problems. The output is a shortlist for investigation, not evidence of a cause or
an estimate of the benefit of a road investment.

**Execution status:** the original October 6–17, 2025 pilot has been rerun and
independently checked. Acquisition of the proposal's 2022–2025 weekday history is
in progress. Do not describe the pilot as a four-year result. Current Caltrans
closure snapshots have been processed through Spark Structured Streaming. The
Atlas free cluster contains the pilot station-days and summaries. Its independent
MQL calculation matches all 562 eligible sections; Atlas Search has also been
verified. All 260 weekdays in 2022 have been downloaded; 2023 acquisition is underway.

## Architecture

```mermaid
flowchart LR
    P[PeMS authenticated serial downloads] --> B[DuckDB: bounded daily landing and source audit]
    M[Dated station metadata] --> S[Spark: historical join, quality screen, windows]
    B --> Z[Mainline Parquet by source date]
    Z --> S
    S --> G[Parquet: intervals, episodes, station-days]
    G --> D[DuckDB: independent SQL checks and EDA]
    G --> A[MongoDB Atlas: station-day documents and section summaries]
    A --> Q[MQL: independent recurrence calculation]
    G --> I[Isolation Forest: chronological held-out anomaly scores]
    L[Caltrans public five-minute closure feed] --> F[Atomic JSON inbox]
    F --> T[Spark Structured Streaming with checkpoint]
    T --> V[Transactional deduplicated closure state]
    G --> U[Streamlit: rankings, section profiles, quality, live context]
    V --> U
    I --> U
```

Spark handles joins and interval windows; it is run locally for verification and
accepts a different Spark master for a cluster. Local execution is not a claim of
a deployed distributed cluster. Daily Parquet files avoid repeatedly decompressing
the full text archive and allow selective column reads. DuckDB provides an
independent SQL implementation. Atlas is for bounded document lookups and MQL
aggregations, rather than the full interval archive. SQLite is a small transactional
streaming demo sink; it is not counted as a class tool.

## Data and definitions

See [data sources](docs/data_sources.md), [data model](docs/data_model.md), and
[validation](docs/validation.md). The full source scope is District 12 mainline
five-minute observations on weekdays during 2022–2025. Weekends are not part of
the primary recurrence question. Missing dates stay in the expected calendar.

A usable interval has at least 80% observed lane points, a finite speed between
0 and 100 mph, and finite nonnegative flow. An episode contains at least three
consecutive usable intervals below 35 mph. A faster interval, an unusable interval,
a gap, or midnight ends an episode. A day needs at least 260 of its expected 288
intervals to be eligible. A section needs at least 80% of expected weekdays in the
analysis period to be ranked. Recurrence is congested eligible days divided by
eligible days. Low-quality days are unknown; they are not zero-congestion days.

## Run

Use Python 3.11 or 3.12 and Java 17 or 21. Keep the execution environment
outside folders that a cloud-sync service can offload. Use the same Python
interpreter for Spark workers (`PYSPARK_PYTHON`) as for the driver. From this repository:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[test]'
pytest -q
```

Download PeMS files after signing into the official Data Clearinghouse. Choose
Station 5-Minute, District 12, and the relevant years. Download serially. Place
the `.txt.gz` files in `data/raw` and dated metadata `.txt` files in `data/metadata`.
The account and downloads are not supplied in this repository.

```bash
oc-congestion batch --raw-dir data/raw --metadata-dir data/metadata \
  --config configs/pilot.json --output artifacts/pilot
oc-congestion verify --output artifacts/pilot
oc-congestion eda --output artifacts/pilot
oc-congestion model --output artifacts/pilot
oc-congestion check-model --output artifacts/pilot
oc-congestion atlas-export --output artifacts/pilot
```

For history that cannot be held as raw files, land completed daily downloads with
`oc_congestion.bronze.ingest_file`. It verifies each daily row count before writing
a completion audit. Pass the landing directory as `--bronze-dir` instead of
`--raw-dir`. Keep the audits even if raw downloads are later removed. Each new run
requires an empty output directory so a previous result is not silently replaced.

```bash
# Supply MONGODB_URI through your local environment; never paste it in a file.
oc-congestion atlas-load --output artifacts/pilot
oc-congestion atlas-search --output artifacts/pilot --query MacArthur1
oc-congestion collect --root artifacts/live --polls 2 --interval 300
oc-congestion stream --root artifacts/live
streamlit run app.py
```

`stream` processes available files and stops. `--continuous` keeps the stream
running. Restart with the same checkpoint and sink to resume. Do not reuse a sink
with a different checkpoint: batch IDs belong to their checkpoint history.
Run `collect` in another terminal for continuing observations. The collector never
polls faster than the published five-minute refresh.

The app reads `OC_RESULTS` (default `artifacts/pilot`) and `OC_LIVE` (default
`artifacts/live`). Without processed data, it explicitly shows the saved check-in
pilot summaries in `examples/pilot`; these are examples, not a fresh run.

## Limits and cost

The metadata archive is sparse. A snapshot date gives the version available to
the analysis, not a verified physical change date. Route/direction conflicts are
quarantined rather than assigned old coordinates. Neighboring detector rankings
can represent the same queue. Flow measures vehicle passages and must not be
summed across detectors as unique travelers. Closures provide current context;
they do not explain historical congestion. The anomaly model prioritizes review
and has no incident ground-truth labels.

Use only free services. No billing account upgrade, paid model API, GKE cluster,
or paid database tier is required. Keep connection strings out of source, ZIPs,
slides, logs and recordings. Stop local collectors when the demo is finished.

### Local working storage

Keep active Spark output, streaming checkpoints and SQLite files on a local disk.
During development, automatic cloud eviction of intermediate Parquet files caused
a read failure. Rebuilding from the preserved gzip downloads in local temporary
storage resolved it. All analytical paths accept absolute directories, and
`OC_RESULTS` and `OC_LIVE` select those directories for the dashboard.

For threshold comparisons after a verified run:

```bash
oc-congestion sensitivity --output artifacts/history
```

The baseline is checked against Spark before alternative thresholds are reported.
See `examples/year_2023` for a complete, independently checked single-year run.
The 2022–2025 final analysis is still being assembled; these examples do not claim
to represent the completed four-year scope.
