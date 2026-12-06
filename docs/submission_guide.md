# Demonstration and submission

The presentation should answer one question: **which monitored Orange County freeway sections should Caltrans District 12 and OCTA investigate first for recurring congestion?** Open with the audience and decision, show how data quality changes the shortlist, then close with the priorities and their limits.

## Evidence mapped to the rubric

| Area | Evidence to show |
|---|---|
| Business problem (20) | Named planning/operations audience, recurring versus isolated congestion, investigation decision |
| Sources and challenges (20) | 2022–2025 PeMS source inventory, metadata, public closure feed, access rights, missing date and quality flags |
| EDA (40) | Filtered population shape and missingness, speed/flow/occupancy distributions, hourly and corridor patterns, outlier review and changing yearly coverage |
| Queries (40) | Five historical SQL files plus the spatial closure join, saved results, independent checks and measured plans; Spark versus DuckDB versus fresh Atlas agreement |
| Pipeline (40) | Bronze/silver/gold map, actual two-worker Spark execution, direct Atlas publication, scheduled streaming and public Cloud Run dashboard |
| Findings (40) | County map and location shortlist, duration/timing, cohort change, quality limits and a demonstration that closes the business question |

## Six-part presentation

The 19-slide deck has exactly six numbered parts. EDA occupies three slides with several related visuals on each. The query, architecture and findings sections receive more space because each carries 40 points.

| Part | Slides | Evidence and purpose |
|---|---|---|
| 1. Business problem | 1–2 | Named Caltrans/OCTA audience and the investigation decision |
| 2. Data sources and challenges | 3–4 | Source size/rate, access, fields and handled source problems |
| 3. Exploratory data analysis | 5–7 | Distributions and ranges, completeness, timing, speed–occupancy relationships, outliers, changing sample composition and design implications |
| 4. Queries and technical work | 8–11 | Five query results, a concrete episode and hourly profile, independent correctness checks, measured query times and held-out anomaly review |
| 5. Architecture and pipeline | 12–14 | Historical and live flow diagrams with labeled transfers and triggers; bronze/silver/gold, two-worker execution and the live application |
| 6. Findings and conclusions | 15–19 | County map of the top ten, fixed-cohort trend, full-history threshold sensitivity, spatial closure review and specific decisions that answer the opening question |

Aim for about 12–13 minutes and stay below 15. Use the notes as cues. Spend roughly 30–45 seconds per analytical slide, with a short live application demonstration during part 5. Close part 6 with the business decisions, then use the repository link on the final slide for a brief GitHub walkthrough. The walkthrough does not introduce another presentation section.

At the start of part 5, state the individual engineering contribution directly: “I built the source audit and metadata reconciliation, the distributed Spark transformations, the independent DuckDB and Atlas checks, the scheduled streaming branch, and the cloud dashboard.” Explain the responsibility of each platform while following the diagram's labeled arrows.

In the public dashboard, use **Analysis queries** to show two checked questions and their results. Briefly open **Query logic** to show where the implementation lives without reading code. **Data quality → Analysis coverage** contains the cloud worker evidence. **Live closure context** shows collection age, timer outcome and the joined closure–location view. First set Freeway to 55, Direction to S and search FOURTH 1 to show 817/879 historical affected days (92.9%) near closure starts. Then switch Direction to N and search MACARTHUR. Show the nearby detector locations and their missing full-period recurrence; explain that this is spatial investigation context, not a same-date association. Clear those filters afterward. Closure reports change, so a named example may disappear from the live feed. If it does, use another current matched report and show the dated saved example on slide 18 without describing it as current. A scheduled closure snapshot is actual arriving data; the dated PeMS file intake is an archived demonstration.

On slide 15, point to Imperial1 on SR-91, then Tustin Ranch and Main 1 on I-5. Explain that the map locates the shortlist and that neighboring detectors may share a queue. Close with the location, inspection window and uncertainty shown on slide 19.

For the repository walkthrough, show the README and architecture, `notebooks/PeMS_Filtered_EDA.ipynb`, source/cloud code, six SQL files in `sql/analysis`, and saved checks in `examples/final` and `examples/cloud`. The notebook contains the complete EDA code and executed visual results, including the raw-to-usable population funnel and the mapped investigation shortlist. Show `scripts/build_priority_map.py` and `data/context/sources.json` briefly if asked how the map is reproduced. Open `examples/final/sensitivity_35_40.csv` to show the full-history rank changes and `closure_context/report.json` for the proximity checks.

## Submission package

The single ZIP contains code, SQL, the executed notebook, the PowerPoint and the application. `00_START_HERE.txt` and `PROJECT_LINKS.html` at the top of the ZIP give the public GitHub and dashboard links and identify the main files. Upload that archive to Canvas. The final submission also includes the approximately ten-minute MP4 or Zoom recording. Keep the recording below fifteen minutes. Raw data is not required; the README identifies source access. Verify repository access from the professor's perspective before submitting. Never show keys, URIs, passwords or tokens in the repository, ZIP, slides or recording.

The `presentation` folder contains the editable PowerPoint with speaker notes. Record the presentation in your own voice, using the deployed cloud system for the demonstration outlined above.

## Interpretation limits

Qualified monitored locations are not the full road network. Adjacent detectors may observe the same queue. Threshold choices affect ranking. Sparse metadata does not reveal exact relocation dates. Unknown days stay unknown. Passages are not unique travelers. Current closures do not establish historical causes, and anomaly flags do not have validated incident accuracy. The system supports an investigation shortlist, not an investment-benefit estimate.
