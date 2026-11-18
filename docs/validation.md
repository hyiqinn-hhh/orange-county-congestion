# Final validation evidence

All results below refer to the complete 2022–2025 run in `examples/final`, rule `cde387f4b2b1e8c6`, Atlas run `e767e93aef3535156cb457b5`. Earlier pilot and annual examples are not final results.

| Check | Full-run evidence |
|---|---|
| Source landing | 1,042 available weekdays; checksums, read-back counts and off-date quarantine |
| Expected calendar | 1,043 weekdays; missing November 28, 2025 retained |
| Typed observations | 314,168,311 matched mainline records; 179,494,835 usable |
| Independent DuckDB reconstruction | 305,613 episodes and 1,093,788 station-days; zero interval-quality, eligibility, episode or period mismatches |
| Additional derived metrics | Daily count, duration, longest episode, passages and section means: zero mismatches |
| Actual Atlas MQL | 321 returned eligible locations; zero differences in eligible days, affected days, recurrence and mean duration |
| Atlas point query | IXSCAN; one key and one document examined; one result |
| Atlas Search | Actual fuzzy Imperial query returns five route/direction-disambiguated locations |
| Model inputs | All 581 held-out rows and earlier baselines match independent SQL; maximum error zero |
| MCP explanations | Three locations, 24 numeric claims; zero unverified number tokens; maximum source error below 1e-8 |
| Streaming restart | Five processed snapshots; 5,171 revisions; 1,029 current records; zero duplicate additions after checkpoint restart |
| Focused tests | 32 pass, including metadata relocation, missing dates, monthly alignment, query cohort guards and streaming failure/retry/removal cases |

See `verification.json`, `derived_measure_verification.json`, `atlas_server_verification.json`, `atlas_verification.json`, `atlas_index_evidence.json`, `atlas_search_result.json`, `model_validation.json`, `explanation_verification.json` and `live_verification.json`. An indexed lookup's reported zero milliseconds is limited by server clock resolution; it is not a zero-latency performance claim.

## Quality and sensitivity

179,494,835 / 314,168,311 records pass the numeric and observed-lane screen (57.1%). 107,104,241 report zero observed lane points (34.1%). Missing/nonfinite speed, flow and occupancy counts and implausible bounds were profiled in `eda_report.json` and `distributions.json`. Quality exclusions remain unknown observations. The qualified period cohort has 321 locations; 263 have episodes and none has episodes on every eligible day.

The independent sensitivity baseline reproduces Spark before changing one parameter per scenario. Speed below 30 mph preserves five baseline top-ten locations; below 40 mph preserves nine. Requiring 90% observed lane points reduces eligibility to 288 and preserves nine. A 20-minute minimum preserves nine. These results show meaningful dependence on the congestion definition.

The annual comparison uses the same 127 locations qualified in every year, equal weight per location. Means are 13.0138, 15.1391, 16.7426 and 18.9331 minutes. Cohort selection, observation coverage and adjacent detectors limit generalization. These values do not establish a countywide causal trend.

## Temporal and model checks

Raw/persisted timestamp bounds were compared on a standard-time day (January 3, 2022) and daylight-time day (July 1, 2025). Both retain 00:00 through 23:55 without a UTC-hour shift. Daylight-saving transition dates are excluded by policy; they occur on Sundays outside this weekday analysis. Episode windows break at missing, faster or unusable records and at midnight.

Isolation Forest trains only on earlier eligible rows. December 31, 2025 is held out: 581 scored rows, 46 review flags, fixed seed 32030. Feature and baseline checks do not validate incident accuracy. Without labeled incidents, flags remain descriptive review aids. MCP-assisted explanations are checked against returned database metrics and make no cause claims.

## Execution and reproducibility limits

The final batch completed in 1,561.5 seconds with Spark 3.5.3 `local[2]`. Local files were used after cloud-offloaded intermediate files caused an earlier failed attempt. The final successful run rebuilt and verified the historical data. Saved derived files support a complete dashboard demonstration without the large interval archive. Source-level checks require rebuilding the omitted interval data from the authenticated raw source.

Streaming uses actual Caltrans JSON and Spark microbatches, plus a transactional sink. It was stopped after the demonstrated collection, not left as a hosted service. Retry handling preserves the last good snapshot. Current closures and historical congestion are not temporally joined to infer causality.
