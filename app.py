"""Research dashboard. Run: streamlit run app.py"""

import json
import os
import time
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Orange County congestion", layout="wide")
root = Path(os.getenv("OC_RESULTS", "examples/final"))
live = Path(os.getenv("OC_LIVE", "artifacts/live"))
if os.getenv("PEMS_BUCKET"):
    @st.cache_data(ttl=30)
    def refresh_cloud(bucket_name, gold_directory, live_directory):
        from oc_congestion.cloud_store import sync
        return sync(bucket_name, gold_directory, live_directory)
    try:
        @st.fragment(run_every="60s")
        def refresh_live_context():
            refresh_cloud(os.environ["PEMS_BUCKET"], str(root), str(live))
            state = live / "status.json"
            signature = state.read_text() if state.exists() else ""
            previous = st.session_state.get("cloud_context_signature")
            st.session_state["cloud_context_signature"] = signature
            if previous is not None and signature != previous:
                st.rerun()
        refresh_live_context()
    except Exception:
        if (root / "cloud_run.json").exists():
            st.warning("The latest cloud refresh is unavailable. Showing the last verified results.")
        else:
            st.error("Verified cloud results are not available.")
            st.stop()
st.title("Recurring freeway congestion in Orange County")
st.write(
    "A screening tool for Caltrans District 12 and OCTA planners and operations staff. Rankings identify monitored sections to investigate. They do not establish congestion causes or justify road expansion."
)


@st.cache_data(ttl=30)
def read_tables(directory):
    candidates = [
        Path(directory),
        Path("examples/final"),
    ]
    for p in candidates:
        if (p / "rankings.parquet").exists():
            rankings = pd.read_parquet(p / "rankings.parquet")
        elif (p / "rankings.csv").exists():
            rankings = pd.read_csv(p / "rankings.csv")
        else:
            continue
        snapshot_path = p / "atlas_query_snapshot.json"
        if snapshot_path.exists():
            from oc_congestion.atlas import checked_query_rankings

            snapshot = json.loads(snapshot_path.read_text())
            for field in ["rule_id", "analysis_start", "analysis_end"]:
                if not rankings[field].astype(str).eq(str(snapshot[field])).all():
                    raise ValueError(
                        "The saved database query belongs to a different analysis"
                    )
            exported_run = p / "atlas_export/run.json"
            if (
                exported_run.exists()
                and json.loads(exported_run.read_text())["run_id"] != snapshot["run_id"]
            ):
                raise ValueError(
                    "The saved database query belongs to a different source run"
                )
            rankings = checked_query_rankings(rankings, snapshot["records"])
            rankings = rankings.sort_values(
                ["recurrence", "mean_episode_min", "station_id"],
                ascending=[False, False, True],
            )
        daily_path = None
        for name in ["station_day.parquet", "section_day_top10.parquet"]:
            if (p / name).exists():
                daily_path = str(p / name)
                break
        return rankings, daily_path, str(p)
    raise FileNotFoundError("No analytical results or committed example found")


@st.cache_data(max_entries=8, show_spinner=False)
def read_daily_detail(path, identity, section_id, file_modified_ns):
    from oc_congestion.serving import read_section_days

    return read_section_days(path, identity, section_id)


rank, daily_path, active_directory = read_tables(str(root))
root = Path(active_directory)
if rank.empty:
    st.info("No sections passed the coverage requirements for this analysis window.")
    st.stop()
identity = "section_id" if "section_id" in rank else "station_version_id"
if st.sidebar.button("Refresh results"):
    st.cache_data.clear()
    st.rerun()
start = rank.analysis_start.iloc[0]
end = rank.analysis_end.iloc[0]
st.caption(
    f"Historical analysis: {start} to {end}. "
    + (
        "Ranking metrics from a verified MongoDB query snapshot. "
        if (root / "atlas_query_snapshot.json").exists()
        else "Local analytical results. "
    )
    + "Current closures can be compared with historical locations in Live closure context."
)
route = st.sidebar.selectbox(
    "Freeway", ["All"] + sorted(rank.Fwy.unique().astype(int).tolist())
)
direction = st.sidebar.selectbox("Direction", ["All", "N", "S", "E", "W"])
q = st.sidebar.text_input("Station name or ID")
selected = rank.copy()
if route != "All":
    selected = selected[selected.Fwy.eq(route)]
if direction != "All":
    selected = selected[selected.Dir.eq(direction)]
if q:
    selected = selected[
        selected.Name.str.contains(q, case=False, regex=False)
        | selected.station_id.astype(str).str.contains(q, regex=False)
    ]
a, b, c = st.columns(3)
a.metric("Eligible monitored sections", len(selected))
b.metric(
    "Sections affected every eligible day",
    int(selected.congested_days.eq(selected.eligible_days).sum()),
)
c.metric("Sections with qualifying episodes", int(selected.congested_days.gt(0).sum()))
tabs = st.tabs(
    [
        "Rankings",
        "Section detail",
        "Data quality",
        "Live closure context",
        "Model review",
        "Annual comparison",
        "Analysis queries",
    ]
)
with tabs[0]:
    st.subheader("Sections to investigate first")
    st.caption(
        "Ordered by recurrence, then mean daily minutes in episodes. Coverage rules apply before ranking."
    )
    show = [
        "station_id",
        "Name",
        "Fwy",
        "Dir",
        "congested_days",
        "eligible_days",
        "recurrence",
        "mean_episode_min",
        "mean_coverage",
    ]
    labels = {
        "station_id": "Station",
        "Name": "Location",
        "Fwy": "Freeway",
        "Dir": "Direction",
        "congested_days": "Days with episodes",
        "eligible_days": "Eligible days",
        "recurrence": "Recurrence (%)",
        "mean_episode_min": "Minutes per eligible day",
        "mean_coverage": "Usable intervals (%)",
    }
    display = selected[show].copy()
    for field in ["recurrence", "mean_coverage"]:
        display[field] = (display[field] * 100).round(1)
    display["mean_episode_min"] = display.mean_episode_min.round(1)
    st.dataframe(
        display.rename(columns=labels), hide_index=True, use_container_width=True
    )
    st.download_button(
        "Download filtered rankings",
        selected.to_csv(index=False),
        "rankings.csv",
        "text/csv",
    )
    points = (
        selected[["Latitude", "Longitude"]]
        .rename(columns={"Latitude": "latitude", "Longitude": "longitude"})
        .dropna()
    )
    points = points[
        points.latitude.between(-90, 90) & points.longitude.between(-180, 180)
    ]
    if len(points):
        st.map(points)
with tabs[1]:
    if selected.empty:
        st.info("No sections match these filters.")
    else:
        sid = st.selectbox(
            "Section",
            selected[identity].tolist(),
            format_func=lambda x: "{Name} · {Fwy:g} {Dir} · Station {station_id}".format(
                **selected[selected[identity].eq(x)].iloc[0].to_dict()
            ),
        )
        row = selected[selected[identity].eq(sid)].iloc[0]
        st.write(
            f"{int(row.Fwy)} {row.Dir}, {row.Name}: {int(row.congested_days)} of {int(row.eligible_days)} eligible days with a qualifying episode."
        )
        notes_file, notes_check = (
            root / "mcp_explanations.json",
            root / "explanation_verification.json",
        )
        if notes_file.exists() and notes_check.exists():
            notes = json.loads(notes_file.read_text())
            checked = json.loads(notes_check.read_text())
            current_run_file = root / "atlas_export/run.json"
            current_run = (
                json.loads(current_run_file.read_text())["run_id"]
                if current_run_file.exists()
                else None
            )
            if (
                notes["run_id"] == checked["run_id"] == current_run
                and checked["unverified_numeric_tokens"] == 0
            ):
                note = next(
                    (n for n in notes["explanations"] if n["section_id"] == sid), None
                )
                if note:
                    with st.expander("Calculated summary"):
                        st.write(note["text"])
                        st.caption(
                            "AI-assisted wording. Numeric claims checked against the analytical results."
                        )
        if "mean_episode_count" in row and "mean_congested_flow" in row:
            duration, frequency, passages = st.columns(3)
            duration.metric(
                "Episode minutes per eligible day", f"{row.mean_episode_min:.1f}"
            )
            frequency.metric(
                "Episodes per eligible day",
                (
                    "<0.01"
                    if 0 < row.mean_episode_count < 0.01
                    else f"{row.mean_episode_count:.2f}"
                ),
            )
            passages.metric(
                "Recorded passages in episodes per day",
                f"{row.mean_congested_flow:,.0f}",
            )
            st.caption(
                "Passages count traffic at this detector. The same traveler can pass several detectors."
            )
        if daily_path is not None:
            d = read_daily_detail(
                daily_path, identity, sid, Path(daily_path).stat().st_mtime_ns
            )
            if d.empty:
                st.info(
                    "The compact example includes daily detail for the top ten sections. Run the pipeline for daily detail at every section."
                )
            d["date"] = pd.to_datetime(d.date)
            d = d.sort_values("date")
            plotted = d.set_index("date")[["episode_minutes"]].copy()
            plotted.loc[~d.set_index("date").eligible, "episode_minutes"] = float("nan")
            st.bar_chart(
                plotted.rename(columns={"episode_minutes": "Episode minutes"}),
                y_label="Minutes in qualifying episodes",
            )
            st.caption(
                "Days failing the observation requirement are gaps, not zero-congestion days."
            )
            shown = d[
                [
                    "date",
                    "coverage",
                    "eligible",
                    "episodes",
                    "episode_minutes",
                    "congested_flow",
                ]
            ].copy()
            shown.loc[
                ~shown.eligible, ["episodes", "episode_minutes", "congested_flow"]
            ] = float("nan")
            shown["coverage"] = (shown.coverage * 100).round(1)
            shown["date"] = shown.date.dt.date
            st.dataframe(
                shown.rename(
                    columns={
                        "date": "Date",
                        "coverage": "Usable intervals (%)",
                        "eligible": "Eligible day",
                        "episodes": "Episodes",
                        "episode_minutes": "Episode minutes",
                        "congested_flow": "Recorded passages",
                    }
                ),
                hide_index=True,
            )
        else:
            st.info(
                "Run the batch pipeline for daily detail. The committed example contains summary results only."
            )
with tabs[2]:
    funnel_path = root / "population_funnel.csv"
    if funnel_path.exists():
        st.subheader("From the source archive to the analytical population")
        funnel = pd.read_csv(funnel_path)
        st.bar_chart(funnel.set_index("stage")[["records"]].rename(columns={"records": "Records"}), horizontal=True)
        st.dataframe(funnel.rename(columns={"stage":"Population", "records":"Records", "excluded_at_stage":"Excluded at this step", "share_of_source":"Share of raw source"}), hide_index=True)
        st.caption("The interval screen precedes daily and period coverage gates. Zero-observed rows are excluded; retained data remain subject to coverage checks.")
    st.write(
        "An interval is usable when observed lane points are at least 80%, speed is between 0 and 100 mph, and flow is nonnegative. An eligible day needs at least 90% usable intervals. Missing or unusable intervals break episodes."
    )
    for name, label in [
        ("eda_report.json", "Data profile"),
        ("verification.json", "Independent calculation checks"),
        ("run.json", "Analysis coverage"),
        ("cloud_verification.json", "Cloud execution checks"),
        ("atlas_verification.json", "Database comparison"),
        ("derived_measure_verification.json", "Frequency and volume checks"),
        ("sensitivity_report.json", "Threshold comparisons"),
        ("explanation_verification.json", "Summary fact checks"),
        ("atlas_search_result.json", "Saved location-search example"),
    ]:
        p = root / name
        if p.exists():
            with st.expander(label):
                st.json(json.loads(p.read_text()))
    st.warning(
        "Excluded stations are not necessarily uncongested. These observations cannot answer the question reliably for those sections."
    )
with tabs[3]:
    st.write(
        "Locate current mainline closure starts near historically monitored sections. Route and direction must match, and locations must be within one mile. This supports operations review; it does not establish a same-date congestion association."
    )
    status_path = live / "status.json"
    if status_path.exists():
        status = json.loads(status_path.read_text())
        if not status.get("closure_success"):
            st.warning("The most recent collection cycle failed; showing the last successful closure snapshot.")
        with st.expander("Collection and processing status"):
            st.json(status)
    pems_path = live / "pems_latest.json"
    if pems_path.exists():
        with st.expander("Latest PeMS arrival processed by Spark"):
            arrival = json.loads(pems_path.read_text())
            st.caption("Source dates: " + ", ".join(arrival.get("dates", [])) + ". This panel reports supplied file arrivals; it does not claim automatic latest-speed retrieval.")
            st.json(arrival)
    p = live / "latest.json"
    if p.exists() and json.loads(p.read_text()):
        closures = pd.DataFrame(json.loads(p.read_text()))
        from oc_congestion.closure_context import join_context
        versions_path = root / "station_versions.csv"
        if versions_path.exists():
            versions = pd.read_csv(versions_path).sort_values("valid_from").drop_duplicates("section_id", keep="last")
            measures = ["eligible_days", "congested_days", "recurrence", "mean_episode_min"]
            locations = versions.merge(rank[["section_id"]+measures], on="section_id", how="left", validate="one_to_one")
            matches = join_context(closures.to_dict("records"), locations)
            if route != "All": matches = matches[matches.freeway.eq(route)]
            if direction != "All": matches = matches[matches.direction.eq(direction)]
            if q: matches = matches[matches.Name.str.contains(q,case=False,regex=False) | matches.station_id.astype(str).str.contains(q,regex=False)]
            st.subheader("Closures near historical monitoring locations")
            st.caption("One row per closure–physical-section pair after revision deduplication. Missing historical recurrence means the section did not qualify for the full-period ranking.")
            view = matches[["closure_key","Name","freeway","direction","begin_name","work","status","start_epoch","end_epoch","distance_miles","recurrence","mean_episode_min"]].copy()
            view["closure_key"] = view.closure_key.str[:12]
            for field in ["start_epoch", "end_epoch"]:
                view[field] = pd.to_datetime(view[field], unit="s", utc=True).dt.tz_convert("America/Los_Angeles").dt.strftime("%b %d %H:%M %Z").fillna("Not specified")
            view["status"] = view.status.map({"upcoming":"Scheduled", "active_reported":"Reported active", "scheduled_window":"Within planned window", "expired_or_unknown":"Expired or unknown"}).fillna(view.status)
            view["recurrence"] = (view.recurrence*100).round(1)
            view = view.round({"distance_miles":2,"mean_episode_min":1})
            st.dataframe(view.rename(columns={"closure_key":"Report ID", "Name":"Historical location","freeway":"Freeway","direction":"Direction","begin_name":"Closure starts at","work":"Work", "start_epoch":"Planned start (California)", "end_epoch":"Planned end (California)", "distance_miles":"Distance (miles)","recurrence":"Historical recurrence (%)","mean_episode_min":"Historical min / eligible day","status":"Report status"}),hide_index=True,use_container_width=True)
            st.caption("Distance is measured to the reported start point, not the full work-zone footprint. Historical coordinates may be dated. The 2026 reports do not overlap the 2022–2025 speed history.")
            st.download_button("Download closure–location matches",matches.to_csv(index=False),"closure_location_matches.csv","text/csv")
        age = (
            time.time()
            - closures.get("seen_in_snapshot_epoch", closures.fetched_epoch).max()
        )
        st.caption(
            f"Snapshot collected {age/60:.0f} minutes ago. "
            + ("Cloud context refreshes automatically while this page is open." if os.getenv("PEMS_BUCKET") else "Use Refresh results after collecting a new snapshot.")
        )
        if age > 900:
            st.warning("The saved closure snapshot is over 15 minutes old.")
        closures["record_age_min"] = (time.time() - closures.source_epoch) / 60
        if route != "All":
            closures = closures[closures.freeway.eq(route)]
        if direction != "All":
            closures = closures[closures.direction.eq(direction)]
        closures["status"] = closures.status.map(
            {
                "active_reported": "Reported active",
                "scheduled_window": "Within planned window",
                "upcoming": "Scheduled",
                "ended": "Reported ended",
                "cancelled": "Cancelled",
                "expired_or_unknown": "Expired or unknown",
            }
        ).fillna(closures.status)
        closures["record_age_min"] = closures.record_age_min.round(1)
        st.dataframe(
            closures[
                [
                    "freeway",
                    "direction",
                    "begin_name",
                    "end_name",
                    "status",
                    "work",
                    "record_age_min",
                ]
            ].rename(
                columns={
                    "freeway": "Freeway",
                    "direction": "Direction",
                    "begin_name": "From",
                    "end_name": "To",
                    "status": "Status",
                    "work": "Work",
                    "record_age_min": "Source revision age (min)",
                }
            ),
            hide_index=True,
            use_container_width=True,
        )
        st.caption(
            "A planned window does not confirm active work. Source revision time and collection time remain separate."
        )
    else:
        st.info(
            "Start the collector and Structured Streaming consumer to show current context. No synthetic live records are displayed."
        )
with tabs[4]:
    p = root / "model_scores.csv"
    st.write(
        "Isolation Forest scores unusual station-days using an earlier historical baseline. It flags cases for review; it does not classify causes or provide a calibrated risk probability."
    )
    if p.exists():
        scores = pd.read_csv(p)
        scores = (
            scores[scores[identity].isin(selected[identity])]
            if identity in scores
            else scores[scores.station_id.isin(selected.station_id)]
        )
        if scores.empty:
            st.info(
                "No held-out scores match these filters. A section needs sufficient coverage on the test date and an earlier baseline."
            )
        st.dataframe(
            scores[
                [
                    "station_id",
                    "date",
                    "episode_minutes",
                    "episode_minutes_median",
                    "anomaly_score",
                    "review_flag",
                ]
            ]
            .round({"anomaly_score": 3})
            .rename(
                columns={
                    "station_id": "Station",
                    "date": "Test date",
                    "episode_minutes": "Episode minutes",
                    "episode_minutes_median": "Earlier median minutes",
                    "anomaly_score": "Unusualness score",
                    "review_flag": "Review flag",
                }
            ),
            hide_index=True,
        )
        st.caption(
            "The table follows the ranking filters. Higher scores indicate more unusual observations."
        )
        with st.expander("Full model run details"):
            st.json(json.loads((root / "model_report.json").read_text()))
    else:
        st.info("Run the model step to produce held-out scores.")
with tabs[5]:
    st.write(
        "The same physical sections must meet the coverage requirement in every year. Each section receives equal weight."
    )
    p = root / "annual_matched_summary.csv"
    if p.exists() and p.stat().st_size > 1:
        comparison = pd.read_csv(p)
        if len(comparison):
            st.caption(
                f"Fixed cohort: {int(comparison.sections.iloc[0])} locations across all routes. Sidebar filters do not change this annual comparison."
            )
            comparison["year"] = comparison.year.astype(str)
            st.line_chart(
                comparison.set_index("year")[["mean_episode_min"]].rename(
                    columns={"mean_episode_min": "Minutes per eligible weekday"}
                ),
                y_label="Minutes per eligible weekday",
            )
            annual_display = comparison.copy()
            annual_display["mean_recurrence"] = (
                annual_display.mean_recurrence * 100
            ).round(1)
            annual_display = annual_display.round(
                {
                    "mean_episode_min": 1,
                    "mean_episode_count": 2,
                    "mean_congested_flow": 0,
                }
            )
            st.dataframe(
                annual_display.rename(
                    columns={
                        "year": "Year",
                        "sections": "Locations",
                        "eligible_section_days": "Eligible location-days",
                        "mean_recurrence": "Mean recurrence (%)",
                        "mean_episode_min": "Minutes per eligible day",
                        "mean_episode_count": "Episodes per eligible day",
                        "mean_congested_flow": "Passages per eligible day",
                    }
                ),
                hide_index=True,
            )
        else:
            st.info("No common cohort meets the coverage requirements in every year.")
    else:
        st.info("Run the full-history analysis and EDA to compare years.")
    scope_path = root / "sensitivity_scope.json"
    if scope_path.exists():
        scope = json.loads(scope_path.read_text())
        st.subheader("Full-history threshold sensitivity")
        st.write(f"The independent 2022–2025 reconstruction retains {scope['shared_top10_35_40']} of the baseline top ten at 40 mph. Mean section episode minutes increase from {scope['mean_section_minutes_35']:.2f} to {scope['mean_section_minutes_40']:.2f} ({scope['mean_burden_change_percent']:.1f}%).")
        st.caption("Equal weight per eligible section. A stable shortlist does not imply stable measured congestion burden.")
        comparison = pd.read_csv(root / "sensitivity_35_40.csv")
        st.dataframe(comparison[comparison.top10_35 | comparison.top10_40][["Name","Fwy","Dir","rank_35","rank_40","mean_episode_min_35","mean_episode_min_40"]].round(2),hide_index=True)

with tabs[6]:
    st.subheader("Five questions behind the investigation priorities")
    st.caption("These results use the full historical analysis. Ranking sidebar filters do not change the query results.")
    questions = {
        "Where should investigation begin?": "01_recurring_hotspots",
        "When did a sustained episode begin and end?": "02_episode_boundaries",
        "Which hours deserve attention?": "03_congestion_timing",
        "How did comparable locations change?": "04_matched_annual_trend",
        "How sensitive are the priorities?": "05_priority_robustness",
    }
    question = st.selectbox("Analysis question", list(questions))
    query_name = questions[question]
    result_path = root / "queries" / (query_name + ".csv")
    verification_path = root / "queries/verification.json"
    if result_path.exists() and verification_path.exists():
        query_report = json.loads(verification_path.read_text())
        checked = next((x for x in query_report["queries"] if x["query"] == query_name + ".sql"), None)
        if checked and checked["passed"]:
            st.success("Result checked: " + checked["validation"])
        result = pd.read_csv(result_path)
        if query_name.startswith("01"):
            shown = result[["priority", "station_id", "Name", "Fwy", "Dir", "eligible_days", "congested_days", "recurrence", "mean_episode_min"]].head(20).copy()
            shown["recurrence"] = (shown.recurrence * 100).round(1)
            shown["mean_episode_min"] = shown.mean_episode_min.round(1)
            st.dataframe(shown.rename(columns={"priority":"Priority", "station_id":"Station", "Name":"Location", "Fwy":"Freeway", "Dir":"Direction", "eligible_days":"Eligible weekdays", "congested_days":"Affected weekdays", "recurrence":"Recurrence (%)", "mean_episode_min":"Minutes per eligible weekday"}), hide_index=True)
        elif query_name.startswith("02"):
            st.caption(f"Station {checked['parameters']['station_id']}, {checked['parameters']['day']}: consecutive usable intervals below the speed cutoff; gaps end an episode.")
            st.dataframe(result.drop(columns=["station_version_id", "section_id"], errors="ignore").rename(columns={"station_id":"Station", "date":"Date", "start":"Start", "end_exclusive":"End (exclusive)", "duration_min":"Duration (minutes)", "flow_sum":"Recorded passages"}), hide_index=True)
        elif query_name.startswith("03"):
            st.caption("Each hour includes every eligible day, including days with no qualifying episode. The example is the highest-ranked historical location.")
            st.bar_chart(result.set_index("hour")[["minutes_per_eligible_day"]].rename(columns={"minutes_per_eligible_day":"Episode minutes per eligible weekday"}))
        elif query_name.startswith("04"):
            st.caption("The same locations qualify in every year; each location receives equal weight. This does not estimate change for the entire county.")
            result["year"] = result.year.astype(str)
            st.line_chart(result.set_index("year")[["mean_episode_min"]].rename(columns={"mean_episode_min":"Minutes per eligible weekday"}))
            shown = result.copy()
            shown["change_from_first_year"] = (shown.change_from_first_year * 100).round(1)
            st.dataframe(shown.rename(columns={"year":"Year", "sections":"Locations", "mean_episode_min":"Minutes per eligible weekday", "change_from_first_year":"Change from first year (%)", "eligible_section_days":"Eligible location-days", "mean_recurrence":"Mean recurrence"}), hide_index=True)
        else:
            overlaps = result.groupby("scenario").baseline_top10_retained.first()
            st.bar_chart(overlaps.rename("Baseline top ten retained"))
            st.caption("A missing scenario rank means the location did not qualify under that definition. Threshold sensitivity changes confidence in priorities.")
            st.dataframe(result.drop(columns=["section_id"], errors="ignore"), hide_index=True)
        sql_path = Path(__file__).parent / "sql/analysis" / (query_name + ".sql")
        if sql_path.exists():
            with st.expander("Query logic"):
                st.code(sql_path.read_text(), language="sql")
        st.download_button("Download result", result_path.read_bytes(), file_name=result_path.name, mime="text/csv")
    else:
        st.info("Checked analytical query results are not available for this analysis.")
