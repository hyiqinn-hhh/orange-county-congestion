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
4. MongoDB: independently group eligible station-day documents using MQL and
   compare recurrence, eligible-day count, congested-day count and mean duration
   to the persisted Spark summaries. Restrict each query to its period and rule.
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

Nineteen domain, metadata and sink tests passed in the development environment.
The Atlas comparison independently matched all 562 pilot sections on eligible days,
congested days, recurrence and mean duration, including the period-eligibility cohort.
The model inputs and training-only baselines independently matched SQL for all 544
held-out rows; a repeat run produced identical scores. Full-history validation
remains pending. The first streaming run processed one snapshot;
a checkpoint restart consumed the second, leaving 953 latest closures and 1,906
distinct source revisions. The checkpoint and transactional sink are retained for another restart.
