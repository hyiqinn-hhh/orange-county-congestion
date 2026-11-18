# Evidence and checks

The pipeline saves machine-readable reports next to results. Numbers in final
slides must be refreshed from the final run, not copied from the earlier pilot.

1. Landing: checksum every completed gzip, validate timestamp/date/district,
   count all source types, and compare retained mainline rows to Parquet readback.
2. Spark: reject malformed keys and duplicate non-DST timestamps; as-of join dated
   metadata; quarantine conflicting route/direction versions; retain zero-coverage
   calendar days in eligibility denominators.
3. Independent DuckDB SQL: recompute usable intervals from numeric fields, then
   independently reconstruct episodes with window-based gap/island logic. Compare
   every daily count and every episode key, duration and passage total.
4. MongoDB: independently aggregate monthly section profiles using MQL and
   compare recurrence, eligible-day count, congested-day count and mean duration
   to the persisted Spark summaries. Restrict each query to its period, rule and source run. The earlier pilot used station-day documents; the full-history export uses compact monthly profiles.
5. Model: use earlier dates for training and the final date for testing. Station
   baselines use training data only. Check key uniqueness and finite scores. An
   anomaly flag is not a verified incident or a probability of congestion.
6. Streaming: ingest two official snapshots five minutes apart, restart with the
   checkpoint, and check that latest-state count does not double. Tests also cover
   retrying a batch, older updates, invalid coordinates and planned/active status.

The revised October pilot independently matched 10,620 calendar station-days and
3,533 episodes with zero mismatches. It excludes station 1222136 because the
traffic source says I-405 northbound while the available metadata says southbound.
The original check-in included that station; the revised result records the reason
for the difference. Source values are not silently changed to make checks agree.

Thirty domain, metadata, ingestion, monthly-profile and streaming-sink tests passed in the development environment. Tests cover unchanged-location merges, relocations, missing metadata snapshots, off-date quarantine, malformed keys and full-snapshot removals.
The Atlas comparison independently matched all 562 pilot sections on eligible days,
congested days, recurrence and mean duration, including the period-eligibility cohort.
The model inputs and training-only baselines independently matched SQL for all 544
held-out rows; a repeat run produced identical scores. Full-history validation
remains pending. The first streaming run processed one snapshot;
a checkpoint restart consumed the second, leaving 953 latest closures and 1,906
distinct source revisions. The checkpoint and transactional sink are retained for another restart.

The complete 2022 run covers all 260 weekdays: 188,023,680 source rows,
76,901,760 mainline rows, 267,020 calendar station-days and 70,100 episodes.
Independent SQL matched all daily and episode results with zero differences.
These are verified single-year results, not a completed 2022–2025 analysis.

A separate two-day synthetic integration check exercises a metadata rename and
a relocation. Spark and independent SQL agree on four station-days, three
episodes and the single section that passes the full-period coverage gate.
Synthetic rows are excluded from reported source and analysis counts.

The revised model was also executed on every available 2023 weekday (all 260).
It retained 78,027,482 mainline records, with 35 records excluded because a station
was absent from the metadata effective on that snapshot date. It found 69,243
episodes. Independent SQL matched all 271,342 calendar station-days, all episodes,
all interval quality flags and the complete 253-section eligible cohort. The
analysis ran in 404.799 seconds with Spark local[2]. These are single-year results.

The `sensitivity` command changes one measurement assumption at a time and
reconstructs episodes from numeric fields in DuckDB. Its baseline must reproduce
the Spark cohort and key metrics before any scenario is reported. In 2023, the
30 mph scenario retains six of the baseline top ten; 40 mph and a 20-minute
minimum each retain nine. Requiring at least 90% observed lane points reduces the
eligible cohort from 253 to 235 while retaining the baseline top ten. These
results support showing threshold choices and coverage together rather than
presenting one ranking as invariant.

Thirty-one tests pass, including collector recovery after an HTTP failure and a
synthetic boundary case for the speed and episode-duration thresholds. Tests in
the local working copy completed in 0.80 seconds. Cloud-only intermediate files
caused a separate read failure in a first 2023 attempt; the successful run rebuilt
all inputs from the original gzip downloads in local temporary storage.
