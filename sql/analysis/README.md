# Analytical queries

Run `oc-congestion queries --output <full-run-directory>`. The directory must include gold tables, station metadata, sensitivity results, and the selected date's silver interval partition. The small committed demo excludes silver history, so it contains query outputs and plans for inspection; rerunning Q2 requires the source-derived partition.

| File | Business question | Technique | Check |
|---|---|---|---|
| 01_recurring_hotspots.sql | Where should investigation begin? | Full-calendar eligibility, metadata join, ranking window | Every cohort member and metric against Spark |
| 02_episode_boundaries.sql | When did sustained congestion occur? | Numeric quality screening, lag and cumulative windows, gap/island grouping | Episode keys, durations and passages against Spark |
| 03_congestion_timing.sql | What hours deserve attention? | Episode expansion, eligible zero-day denominators, hourly aggregation | Conservation of daily minutes |
| 04_matched_annual_trend.sql | How did comparable locations change? | Annual eligibility, fixed cohort, first-value window | Independent pandas calculation |
| 05_priority_robustness.sql | How sensitive are priorities to definitions? | Scenario joins, rank changes, overlap windows | Each scenario against the sensitivity report |

The runner binds parameters, writes CSV results and `EXPLAIN ANALYZE` output, records SQL hashes and wall times, and fails on disagreement. Runtime measurements identify the actual environment and are not presented as distributed benchmarks. Query 2 reads one date partition; other queries scan bounded gold summaries.

`05` compares independently reconstructed sensitivity outputs; it does not repeat the interval reconstruction itself. The separate `oc-congestion sensitivity` command builds those inputs from numeric silver fields. SQL and actual returned Atlas MQL also agree on the complete 321-location historical cohort in the source-run evidence.
