# Data sources and access

## PeMS historical observations

Official portal: https://pems.dot.ca.gov/ (authenticated Data Clearinghouse). Selection: District 12, Station 5-Minute, weekdays January 1, 2022 through December 31, 2025. Daily file pattern: `d12_text_station_5min_YYYY_MM_DD.txt.gz`. All 1,042 available weekday files were downloaded: 260 in 2022, 260 in 2023, 262 in 2024 and 260 in 2025. Expected calendar: 1,043 weekdays. November 28, 2025 is unavailable in the inspected archive; it stays in coverage denominators.

The files contain 766,856,056 original source rows across station types, occupying 17,662,602,133 compressed bytes. Source audit and metadata join retain 314,168,311 matched mainline observations. `examples/final/manifest.json` records source identities and checksums; `run.json` records run statistics. Do not add row counts from older development examples to these totals.

The source has 52 comma-separated columns: twelve station-level fields followed by five fields for each of eight lanes. The landing layer uses an explicit schema, preserves the station fields for mainline analysis, verifies the source date and district, and compares written/read-back counts. One February 1, 2023 file appends 158,193 off-date rows; these are retained in quarantine and excluded from the filename day. They are not silently counted twice. Dates and numbers are parsed explicitly; duplicate non-DST keys fail.

## Dated metadata

Three official dated station snapshots (651,895 bytes total) provide route, direction, names, type and network position. Exact filenames/checksums appear in `metadata_manifest.json`: `d12_text_meta_2021_05_18.txt`, `d12_text_meta_2023_09_21.txt` and `d12_text_meta_2023_12_05.txt`. Snapshot validity is an analytical as-of interval, not a confirmed physical change date. Relocations create distinct section identities. Thirty-five boundary observations have no effective metadata match. One station version, `1222136@2023-12-05`, conflicts between northbound I-405 traffic records and southbound metadata; the conflicting version is excluded rather than reassigned. The saved conflict report contains 62,942 route/direction-conflicting records; that is not the total number of records excluded by the version-wide rule.

## Current lane closures

Official JSON: https://cwwp2.dot.ca.gov/data/d12/lcs/lcsStatusD12.json

Official documentation: https://cwwp2.dot.ca.gov/lane-closure.html

The public HTTPS feed refreshes approximately every five minutes. The collector enforces at least 300 seconds between attempts and records collection time separately from source revisions. Five actual full snapshots were processed on November 18, 2026; actual poll intervals are saved. This source provides current corridor context only. Planned windows do not automatically mean a closure is presently active, and current reports do not establish historical causes.

## Access and redistribution

Raw authenticated PeMS downloads are omitted from the repository and submission archive. Reproduction requires the reader's own PeMS access. Small derived results, source checksums, configuration, SQL, code and checked reports are supplied. The saved closure sample is public source material with its collection timestamp. No account credentials are included.
