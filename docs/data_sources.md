# Data sources and access

## PeMS historical observations

Official portal: https://pems.dot.ca.gov/ (authenticated Data Clearinghouse). Selection: District 12, Station 5-Minute, weekdays January 1, 2022 through December 31, 2025. Daily file pattern: `d12_text_station_5min_YYYY_MM_DD.txt.gz`. All 1,042 available weekday files were downloaded: 260 in 2022, 260 in 2023, 262 in 2024 and 260 in 2025. Expected calendar: 1,043 weekdays. November 28, 2025 is unavailable in the inspected archive; it stays in coverage denominators.

The files contain 766,856,056 original source rows across station types, occupying 17,662,602,133 compressed bytes. Source audit and metadata join retain 314,168,311 matched mainline observations. `examples/final/manifest.json` records source identities and checksums; `run.json` records run statistics.

The source has 52 comma-separated columns: twelve station-level fields followed by five fields for each of eight lanes. The landing layer uses an explicit schema, preserves the station fields for mainline analysis, verifies the source date and district, and compares written/read-back counts. One February 1, 2023 file appends 158,193 off-date rows; these are retained in quarantine and excluded from the filename day. They are not silently counted twice. Dates and numbers are parsed explicitly; duplicate non-DST keys fail.

## Dated metadata

Three official dated station snapshots (651,895 bytes total) provide route, direction, names, type and network position. Exact filenames/checksums appear in `metadata_manifest.json`: `d12_text_meta_2021_05_18.txt`, `d12_text_meta_2023_09_21.txt` and `d12_text_meta_2023_12_05.txt`. Snapshot validity is an analytical as-of interval, not a confirmed physical change date. Relocations create distinct section identities. Thirty-five boundary observations have no effective metadata match. One station version, `1222136@2023-12-05`, conflicts between northbound I-405 traffic records and southbound metadata; the conflicting version is excluded rather than reassigned. The saved conflict report contains 62,942 route/direction-conflicting records; that is not the total number of records excluded by the version-wide rule.

## Current lane closures

Official JSON: https://cwwp2.dot.ca.gov/data/d12/lcs/lcsStatusD12.json

Official documentation: https://cwwp2.dot.ca.gov/lane-closure.html

The public HTTPS feed refreshes approximately every five minutes. The collector enforces at least 300 seconds between attempts and records collection time separately from source revisions. A persistent cloud collector polls on a five-minute timer and Spark Structured Streaming consumes the arriving full snapshots. Collection status and the latest successful snapshot are published to Cloud Storage for the dashboard. The local example is a timestamped saved sample; the public dashboard uses cloud collection. The operational query matches current mainline closure starts to historical physical sections using freeway, direction and a one-mile great-circle radius. Planned windows do not automatically mean a closure is presently active, and current reports do not establish historical causes.

## Geographic context for the location shortlist

The priority map joins the checked ranking to the station coordinates already supplied by the dated PeMS metadata. Two small public layers provide geographic reference:

| Source | Obtained and size | Role and rights |
|---|---|---|
| U.S. Census Bureau TIGERweb, county 06059 | Public ArcGIS query, WGS84 GeoJSON; one Orange County feature, 2,539 bytes | County outline. U.S. government geographic data; Census attribution retained |
| Caltrans State Highway Network Postmiles, `County='ORA'` | Public ArcGIS query, WGS84 GeoJSON; 142 highway line features, 41,846 bytes | Freeway context. California Open Data identifies Creative Commons Attribution and no restrictions on public use; Caltrans attribution retained |

The [Census service documentation](https://www.census.gov/data/developers/data-sets/TIGERweb-map-service.html) and [Caltrans dataset](https://data.ca.gov/@caltrans/state-highway-network-postmiles) describe the sources. The exact query URLs, retrieval times and checksums are in [`data/context/sources.json`](../data/context/sources.json). Geometry was retrieved on December 6, 2026 and generalized at the source for a small overview map. It is cartographic context, not evidence of road conditions during 2022–2025.

`python scripts/build_priority_map.py` reproduces the figure and top-ten coordinates from the repository. The map checks require ten unique qualified sections with valid coordinates, verify that they fall inside the county, and preserve the checked recurrence and duration values. North is up; a local equirectangular projection approximates miles at Orange County's latitude. Closely spaced detectors can observe the same queue, so ten points do not imply ten independent bottlenecks.

## Access and redistribution

Raw authenticated PeMS downloads are omitted from the repository and submission archive. Reproduction requires the reader's own PeMS access. Small derived results, source checksums, configuration, SQL, code and checked reports are supplied. The saved closure sample is public source material with its collection timestamp. No account credentials are included.

## Acquisition, layers and source rights

PeMS is Caltrans's freeway Performance Measurement System. The analysis uses timestamp, station ID, district, freeway, direction, station type, segment length, sample count, percent observed, total flow, occupancy and average speed. The remaining lane-level fields are present in the source schema but do not drive this station-level congestion definition. Observed-lane coverage is essential because reported measurements can include imputed values.

Source files were obtained through authenticated, serial browser downloads under the operator's PeMS access. The Clearinghouse restricts automated website retrieval; the project does not automate its login or scrape download links. It does not assert an unrestricted redistribution license for the authenticated raw archive. Readers must obtain their own access and comply with the source terms. Raw downloads remain outside the repository and submission ZIP.

The complete audited bronze history is in private Cloud Storage. Source landing occurs before upload; the full silver/gold transformation runs on distributed cloud Spark. Every five minutes, the cloud intake also discovers newly supplied authorized files in `bronze/incoming/raw/`, preserves source-generation identities, audits the file and consumes new bronze via Spark Structured Streaming. An October 3, 2025 archived file demonstrates this intake; it is not described as a current PeMS feed. Unknown metadata, conflicting route/direction, duplicate keys, revised source objects and DST transition-day arrivals require explicit handling.

The public closure feed is collected automatically from Caltrans's documented endpoint. It supplies a spatial investigation join to historical locations, with date compatibility reported separately. Fetch time, source revision time and planned work windows remain separate. No separate NOAA, incident or demographic dataset is implied.

## Analytical population

The source contains 766,856,056 records; 314,388,496 are mainline before date checks. Removing 64,701 off-date mainline rows leaves 314,323,795. Effective metadata reconciliation retains 314,168,311: 35 records are unmatched and 155,449 belong to the excluded conflicting version. The observed-share and numeric-validity screen retains 179,494,835 intervals. Of 134,673,476 quality exclusions, 107,104,241 have zero observed coverage and 27,569,235 fail the remaining screen. The full funnel is reproducible with `python -m oc_congestion.evidence --output examples/final`. No exclusion is subtracted twice.

The screened interval population is the basis for EDA. Daily coverage and full-period eligibility then determine which sections can be ranked. Neither removing imputed observations nor screening the EDA reduces the volume originally ingested or the cloud execution demonstrated.

## Closure-to-location linkage

The saved December 2, 2026 sample contains 632 reports. After mainline, status, route, direction and distance checks, 215 unique reports match 215 historical sections in 1,048 unique pairs; 65 sections pass the historical period gate. These are report identities, not independent construction projects. Radius sensitivity is saved alongside the results. MacArthur SR-55 northbound detector locations are 0.61–0.77 miles from a reported MacArthur closure start, but those sections lack full-period eligibility. Their recurrence remains unknown in the comparison.

The closure dates and the 2022–2025 traffic window do not overlap. The analysis therefore supports location-specific operational review, without estimating same-date episode co-occurrence or a closure effect. A contemporaneous study requires traffic observations and retained closure snapshots for the same dates.
