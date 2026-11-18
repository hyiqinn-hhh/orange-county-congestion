# Submission guide

The final submission has three parts: the private repository link, a ZIP of the project materials, and an approximately ten-minute walkthrough MP4. The student must arrange instructor access to the private repository and upload the files to the course portal. This project has not been submitted to that portal automatically.

## Evidence mapped to the rubric

| Rubric area | Evidence |
|---|---|
| Business problem (20) | README framing; slides 1–2 and 15; distinguish repeated congestion from an isolated day |
| Sources and challenges (20) | Source manifest and data_sources.md; slide 3; missing date, appended records, sparse metadata and observed/imputed coverage |
| EDA (40) | Six saved figures; distributions and missingness report; slides 6–8; annual matched cohort and sensitivity |
| Queries (40) | Spark windows, independent DuckDB SQL and actual Atlas aggregation; query snapshot, Search and indexed explain evidence; slides 9–12 |
| Pipeline (40) | Rebuildable CLI and explicit data model; real Structured Streaming and checkpoint restart; slides 4–5 and 14; working app |
| Findings (40) | Qualified hotspots, isolated-day contrast, matched annual trend, threshold dependence and limits; slides 9–11 and 15 |

The three class tools are Spark, DuckDB and MongoDB Atlas. The streaming branch uses a real public feed. The AI component includes a chronological anomaly model plus MCP-assisted summaries with numeric checks. The key ranking results are checked independently across Spark, SQL and server-returned MQL for the complete eligible cohort.

## Demonstration sequence

1. Run the saved demo using the README commands.
2. Rankings: show 321 eligible locations; search Imperial and filter SR-91 westbound.
3. Section detail: open Imperial1; explain 845/877, duration, daily eligibility and passages.
4. Annual comparison: explain the fixed 127-location cohort and its scope.
5. Model review: show the held-out date, review flags and absence of incident accuracy claims.
6. Live closures: show collection age, source age and planned versus reported activity.
7. Data quality: show the independent checks and sensitivity results.

The supplied MP4 uses synthetic narration, disclosed in the deck and transcript, over slides and actual captured application views. It is a rendered walkthrough rather than a continuous recording of mouse interactions. Review course rules on narration and replace it with your own recording if required. The editable PPTX and timestamped transcript support that replacement.

## Limits to explain if asked

Coverage-qualified monitored locations are not the entire road network. The 35 mph definition is a measurement choice. Adjacent detectors may share a queue; passages are not unique travelers. Sparse metadata prevents exact historical relocation dates. Missing days remain unknown. Current 2026 closure context does not explain historical 2022–2025 congestion. Optional near-real-time PeMS speed-pattern alerts were not implemented.
