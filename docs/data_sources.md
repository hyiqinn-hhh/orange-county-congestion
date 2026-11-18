# Sources and acquisition

## Historical detector data

[Caltrans PeMS Data Clearinghouse](https://pems.dot.ca.gov/?dnode=Clearinghouse),
Station 5-Minute, District 12. The proposal scope is 2022–2025. Access requires a
PeMS account. The browser downloads files serially; the ingestion module reads
local files and performs no authenticated retrieval. PeMS records downloads and
instructs batch tools to visit links serially, so concurrent requests are avoided.

An earlier inventory found 1,459 daily files and approximately 24.54 GB compressed
across these years. This is an inventory, not a claim that all files have already
been downloaded. The actual executed dates, compressed bytes and SHA-256 values
are recorded in each run's manifest and daily landing audits. The October pilot
contains ten weekdays and 7,450,560 rows across all station types. Each record has
twelve station-level fields followed by repeated lane fields, up to 52 columns.

Only mainline (`ML`) traffic is used for the primary rankings. All source types are
counted in landing audits. The observed-share field measures the fraction of
lane points observed rather than imputed; a non-null speed is not sufficient
evidence of an observed measurement. Missing records and imputed records are
reported separately.

Station Metadata comes from the same clearinghouse. The snapshots obtained for
this execution are May 18, 2021; September 21, 2023; and December 5, 2023. There are
no 2022, 2024 or 2025 District 12 snapshots shown in the available listing. The
pipeline uses the latest preceding snapshot for each station and records conflicts.
Sparse snapshots remain a limitation even after versioning.

Use is for this academic analysis under the account's applicable access terms and
[Caltrans conditions](https://dot.ca.gov/conditions-of-use). Raw authenticated
downloads are not redistributed in the repository or submission ZIP. Source links
and instructions allow a reviewer with authorized access to obtain the data.

## Current lane-closure context

[Caltrans lane-closure feed documentation](https://cwwp2.dot.ca.gov/lane-closure.html)
publishes JSON refreshed every five minutes. The collector uses the public
[District 12 JSON feed](https://cwwp2.dot.ca.gov/data/d12/lcs/lcsStatusD12.json).
[Field definitions](https://cwwp2.dot.ca.gov/documentation/lcs/lcs-field-description.html)
explain the source timestamps, planned closure schedule and activity flags.
No API key or PeMS cookie is needed. On November 17, 2026, each of two snapshots
contained 953 records. Actual fetch times and checksums are saved with the run.

The source is a full snapshot, not a log of new events. Repeated records must not
be counted as new closures. Source record time, poll time, planned start/end and
reported activity are separate fields. Freshness flags describe record timestamp
age at ingestion; the app must also show how old its saved snapshot is now.

The travel-time feed was inspected but not selected: its live field names differed
from the documented schema, some coordinates were placeholders and units could
not be established reliably. No delay or speed measure is inferred from it.
