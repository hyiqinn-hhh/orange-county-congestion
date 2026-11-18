# Data model

| Dataset | Grain and key | Purpose |
|---|---|---|
| Source audit | One downloaded date; date + source checksum | Coverage, size, source row counts, repeatable provenance |
| Bronze mainline Parquet | One station × local five-minute timestamp; original twelve station fields | Bounded ingestion without retaining the entire compressed archive |
| Station version | One station × dated metadata snapshot; `station_version_id` | Route, direction, coordinates, name, lanes; effective interval for as-of joins |
| Clean traffic | One station version × local five-minute timestamp × rule | Numeric observations and quality flags; partitioned by date |
| Episode | One station version × date × episode start × rule | Consecutive low-speed intervals, end-exclusive timestamp, duration and passages |
| Station-day | One station version × calendar date × rule | Expected intervals, observed coverage, eligibility and episode metrics, including missing days |
| Section summary | One station version × analysis start/end × rule | Eligible-day denominator, recurrence, duration and ranking |
| Closure revision | Closure identity × payload hash | Preserve source revisions and deduplicate repeat polls |
| Latest closure | Closure identity | Latest known state, source/fetch times, planned versus reported activity |
| Model score | Station version × held-out date × model configuration | Review priority with training dates, baseline and score |

The rules hash includes period and analytic thresholds, but excludes Spark resource
settings. Documents include the period and rule so different runs cannot be mixed.
Station IDs identify sensors, not independent congestion events. Metadata versions
avoid joining all historical data to the most recent configuration.

PeMS clearinghouse timestamps are local strings without an offset or fold marker.
The conservative implementation excludes daylight-saving transition dates rather
than guessing the repeated hour. The weekday-only primary analysis does not
include those Sunday transitions. Duplicate keys on other days fail validation.

Closures join the historic shortlist at route/direction level for navigation only.
Postmile prefixes and sparse metadata prevent treating that match as a verified
point-level exposure. A closure record whose schedule covers the current time is
not labeled actively reported unless its source activity flag says so.
