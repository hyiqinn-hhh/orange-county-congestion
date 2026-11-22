# Data model

Bronze preserves source fields and provenance. Silver contains typed, quality-flagged observations joined to dated station metadata. Gold contains episodes and decision-ready daily, monthly and period summaries. See [cloud pipeline](cloud_pipeline.md) for storage paths, runtime responsibilities and streaming behavior.

| Dataset | Grain and key | Purpose |
|---|---|---|
| Source audit | Downloaded file + checksum | Source bytes, row counts, date coverage and provenance |
| Bronze mainline Parquet | Station × local five-minute timestamp | Preserve the original twelve station fields for mainline analysis |
| Quarantine | Source file × original record | Retain records whose timestamp falls outside the filename date |
| Station version | Station × dated metadata snapshot; `station_version_id` | Effective intervals for historical metadata joins |
| Physical section | Station ID × route × direction × network position; `section_id` | Combine unchanged locations across snapshots; separate relocations |
| Clean traffic | Station version × local five-minute timestamp × rule | Numeric observations, quality flags and physical section identity |
| Episode | Station version × date × episode start × rule | Consecutive low-speed intervals, end-exclusive timestamp, duration and recorded passages |
| Station-day | Station version × calendar date × rule | Expected intervals, observed coverage, eligibility and episode metrics, including missing days |
| Section summary | Physical section × analysis period × rule × run | Eligible-day denominator, recurrence, duration, episode frequency and ranking |
| Section month | Physical section × month × rule | Additive counts for annual comparisons and document aggregation |
| Atlas section history | Physical section × analysis period × rule × run | Named, aligned monthly arrays of coverage and congestion measures |
| Closure revision | Closure identity × payload hash | Source revisions and repeat-poll deduplication |
| Snapshot membership | Poll time × closure identity | Remove absent closures from the current full-feed snapshot |
| Model score | Physical section × held-out date × model configuration | Review priority with training dates, baseline and score |

A station version supports an as-of join; it is not the primary ranking unit. Names
and lane counts may change without moving a detector. The section key uses the
station ID, freeway, direction and absolute postmile (coordinates are a fallback).
Unknown positions are not merged across snapshots. A changed position creates a
new section. Metadata validity ends at the next available district snapshot,
including when a station disappears from that snapshot.

The section coverage gate uses every weekday in the requested analysis period.
A newly installed or relocated detector therefore cannot qualify by showing high
coverage over only its short operating window. Recurrence is the number of
eligible days with an episode divided by eligible days. Mean episode minutes and
recorded congestion flow include zero-congestion eligible days. Episode count per
eligible day measures frequency separately from the fraction of days affected.
Flow counts vehicle passages at a detector; it does not count unique travelers.

The rules hash includes the model version, period and analytic thresholds, but
excludes Spark resource settings. An additional run identifier fingerprints the
source checksums and metadata. Atlas aggregations filter that identifier to avoid
combining revisions of the same period. Monthly arrays share one month index and
are checked for equal length; their additive values reproduce the local summary.

PeMS timestamps are local strings without an offset or fold marker. The pipeline
excludes daylight-saving transition dates rather than guessing the repeated hour.
The weekday analysis does not include these Sunday transitions. Duplicate keys on
other days fail validation. Unparseable timestamps and incorrect district values
fail ingestion. Off-date records are retained in quarantine and excluded from the
filename date, preventing appended next-day records from being counted twice.

The closure feed is a sequence of full snapshots. Current membership follows the
newest poll, while payload selection preserves the newest source revision. Planned
schedule windows are distinguished from reported activity. Route/direction matches
provide navigation context only; they do not establish point-level exposure or
explain historical congestion.
