# Validation evidence

Results refer to the complete available 2022–2025 weekday history in `examples/final`, rule `cde387f4b2b1e8c6`, source identity `e767e93aef3535156cb457b5`.

| Check | Evidence |
|---|---|
| Source landing | 1,042 weekday files; checksums, read-back counts and off-date quarantine |
| Calendar | 1,043 expected weekdays; missing November 28, 2025 retained in denominators |
| Numeric quality | 314,168,311 matched mainline records; 179,494,835 usable |
| Independent DuckDB reconstruction | 305,613 episodes and 1,093,788 calendar section-days; zero interval-quality, eligibility, daily, episode or period mismatches |
| Distributed execution | Spark 3.5.3 on YARN; input tasks on both `pems-history-w-0` and `pems-history-w-1`; 1,692.074 seconds |
| Five analytical queries | All five pass; result CSVs, bound parameters, hashes, timings and plans in `queries/` |
| Fresh Atlas aggregation | 321 returned sections; zero differences in eligible days, affected days, recurrence and mean episode minutes |
| Atlas indexed lookup | IXSCAN; one key and one document examined; one result |
| Atlas Search | Returned fuzzy Imperial query with five route/direction-disambiguated locations |
| Model inputs | All 581 held-out rows and training-only baselines match independent SQL; maximum error zero |
| MCP explanations | Three locations, 24 checked numeric claims; maximum source error below 1e-8 |
| Tests | 32 pass, covering metadata relocation, missing dates, monthly alignment, cohort guards and streaming failure/retry/removal behavior |

## Cloud publication

Historical Dataproc job `f3b2fee1660e4e60b5bfb0e7b8b33ac6` completed successfully. Its Spark application is `application_1795402693503_0001`. The driver reads complete audited bronze from Cloud Storage and writes silver and checked gold. The measured runtime is the Spark batch stage, not the entire ingest, verification and deployment workflow. It is not a speedup claim against local execution.

Atlas publication job `bd5caa3d7000471693b997ff403fb138` loaded these cloud-derived section documents, ran MQL on the actual Atlas server and checked every eligible section. `atlas_query_snapshot.json` records the returned values and query time, November 23, 2026 at 03:37:39 UTC. The private `gold/current.json` records `verified=true` and `atlas_live_verified=true`. The app consumes this checked publication. A page load does not make a new database request.

The runtime identity reads the database URI from Secret Manager. The Atlas user has read/write access only to `oc_congestion`, and network access is limited to the processing computer's IP. No credential is included in the repository or package.

## Quality and sensitivity

179,494,835 / 314,168,311 records pass the quality screen (57.1%). 107,104,241 report zero observed lane points (34.1%). Missing/nonfinite speed, flow, occupancy and implausible bounds are profiled in `eda_report.json` and `distributions.json`. Excluded observations stay unknown. Of 321 qualified sections, 263 have qualifying episodes; none is affected on every eligible day.

The sensitivity baseline independently reproduces Spark before changing one parameter per scenario. A speed threshold below 30 mph preserves five baseline top-ten locations; below 40 mph preserves nine. Requiring 90% observed lane points reduces eligibility to 288 and preserves nine. A 20-minute episode minimum preserves nine. Priorities therefore depend on the congestion definition.

The annual comparison keeps the same 127 qualified locations in every year, weighted equally. Mean minutes are 13.0138, 15.1391, 16.7426 and 18.9331. Coverage selection and adjacent detectors limit generalization; the comparison does not establish a countywide causal trend.

## Temporal and AI checks

Raw and persisted timestamp bounds match on January 3, 2022 and July 1, 2025: 00:00 through 23:55 without a UTC-hour shift. DST transition days require explicit review and are outside this weekday analysis. Missing, unusable and faster records, plus midnight, break episode windows.

Isolation Forest uses only earlier eligible rows for training; December 31, 2025 is held out. There are 581 scored rows and 48 review flags, with fixed seed 32030. Feature and baseline checks establish input correctness, not incident-detection accuracy. MCP-assisted explanations are checked against database metrics and make no causal claims.

## Streaming and reproducibility

The cloud collector retrieves actual public Caltrans closure JSON on a five-minute schedule. Spark consumes each arrival with a durable checkpoint; a transactional sink distinguishes source revisions from current full-snapshot membership. A failed poll preserves the last good snapshot. The dashboard displays collection age and failure status.

Authorized PeMS files supplied to the incoming raw prefix are audited and processed by another Spark stream. The archived October 3, 2025 file is an intake demonstration, not evidence of automatic latest-speed retrieval. Its source date is displayed. No automatic Clearinghouse website download is claimed. Cloud streaming evidence is recorded separately in `examples/cloud`.

Saved gold supports an offline demonstration without raw source files. Rebuilding source checks or query 2 requires the omitted silver archive and authorized PeMS downloads. Query wall times are measured DuckDB executions on the cloud driver with two threads; they are not distributed Spark benchmarks. An indexed lookup's reported zero milliseconds reflects server clock resolution, not zero network latency.

## Population and full-history robustness

`population_funnel.json` reconciles the source manifest, cloud run and EDA population with exact stage counts and input hashes. `sensitivity_scope.json` identifies the full 2022–2025 history and independently rechecks every baseline section metric against the saved Spark ranking. The 35/40 mph comparison retains nine top-ten locations. S OF 22 moves from rank 10 to 11; STATE COLLEGE moves from 15 to 10. Mean section episode minutes rise from 21.1854 to 34.9223 (+64.8%). Rank stability and burden stability answer different questions.

## Spatial operational query

The closure join checks latest-revision deduplication, exact freeway/direction, noncancelled mainline reports and a one-mile great-circle radius. A scalar calculation independently checks every returned distance and reconstructs the complete expected closure–section pair set. Unique closure–section pairs and three proximity radii are checked. Source identities, SQL hash, query environment and measured local runtime accompany the result. Tests cover repeated revisions, moved closure coordinates, opposite directions, other routes, ramps and cancelled reports. The output is spatial context; the absence of overlapping source years prevents a same-date episode association test.

## Dashboard daily-detail reads

The dashboard filters Parquet to one selected section and seven required fields before converting to pandas. It retains ineligible days and eligible days with no episodes. The full calendar remains available in the serving file; it is not copied into each browser session. The daily-detail cache holds at most eight section results.

The three leading section views each return all 1,043 calendar days and agree exactly with an independent DuckDB selection of the same fields. Focused tests also check eligibility gaps, zero-episode days, and an unmatched section. The local suite contains 36 passing tests. The saved historical cloud test receipt remains evidence for its original runtime bundle.
