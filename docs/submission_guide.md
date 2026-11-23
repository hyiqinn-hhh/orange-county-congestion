# Demonstration and submission

The presentation should answer one question: **which monitored Orange County freeway sections should Caltrans District 12 and OCTA investigate first for recurring congestion?** Open with the audience and decision, show how data quality changes the shortlist, then close with the priorities and their limits.

## Evidence mapped to the rubric

| Area | Evidence to show |
|---|---|
| Business problem (20) | Named planning/operations audience, recurring versus isolated congestion, investigation decision |
| Sources and challenges (20) | 2022–2025 PeMS source inventory, metadata, public closure feed, access rights, missing date and quality flags |
| EDA (40) | Shape/missingness, speed and coverage distributions, hourly timing, matched annual cohort and sensitivity charts |
| Queries (40) | Five SQL files, results, independent checks and measured plans; Spark versus DuckDB versus fresh Atlas agreement |
| Pipeline (40) | Bronze/silver/gold map, actual two-worker Spark execution, direct Atlas publication, scheduled streaming and public Cloud Run dashboard |
| Findings (40) | Shortlist, duration/timing, cohort change, quality limits and a demonstration that closes the business question |

## Ten-minute story

| Approximate time | Content |
|---|---|
| 0:00–1:00 | Business problem, named audience and what the answer changes |
| 1:00–2:00 | PeMS sources, complete available weekday size, fields, rights and challenges |
| 2:00–3:00 | Architecture, three class platforms, bronze/silver/gold and model |
| 3:00–4:30 | EDA, missingness and how quality rules shape eligibility |
| 4:30–6:00 | Findings, hourly timing, annual cohort and sensitivity; state supported decisions |
| 6:00–9:00 | Live dashboard, a few substantial queries with results/SQL, cloud worker evidence, fresh streaming collection and model review |
| 9:00–10:00 | Conclusions and quick repository walkthrough |

Use the public dashboard for the cloud demonstration. Show Imperial1's 845/877 denominator and 220.8 daily episode minutes. Use **Analysis queries** to show recurrence, annual comparison and robustness results with their SQL and passed checks. **Data quality → Analysis coverage** contains both actual worker hosts. **Live closure context** shows collection age and the current timer outcome. A scheduled closure snapshot is actual live data; the archived PeMS arrival is an intake demonstration.

End in GitHub: README and architecture → `src/oc_congestion` → `cloud` → five files in `sql/analysis` → checked outputs in `examples/final` and `examples/cloud` → dependency/run instructions. This connects implementation to results without narrating development history.

## Submission package

Submit the accessible GitHub link, a ZIP containing code/SQL/notebooks if any/slides/application, and the approximately ten-minute MP4 or Zoom recording. Keep the recording below fifteen minutes. Raw data is not required; the README identifies source access. Verify repository access from the professor's perspective before submitting. Never show keys, URIs, passwords or tokens in the repository, ZIP, slides or recording.

The cloud implementation and saved evidence are reproducible from the repository. Slides and the recording must present the same cloud architecture, source counts and findings. The `presentation` folder contains presentation materials; review them against this story before the final recording rather than assuming they document a deployment they do not show.

## Interpretation limits

Qualified monitored locations are not the full road network. Adjacent detectors may observe the same queue. Threshold choices affect ranking. Sparse metadata does not reveal exact relocation dates. Unknown days stay unknown. Passages are not unique travelers. Current closures do not establish historical causes, and anomaly flags do not have validated incident accuracy. The system supports an investigation shortlist, not an investment-benefit estimate.
