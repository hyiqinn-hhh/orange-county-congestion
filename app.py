"""Research dashboard. Run: streamlit run app.py"""

import json
import os
import time
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Orange County congestion", layout="wide")
root = Path(os.getenv("OC_RESULTS", "artifacts/pilot"))
live = Path(os.getenv("OC_LIVE", "artifacts/live"))
if os.getenv("PEMS_BUCKET"):
    @st.cache_data(ttl=30)
    def refresh_cloud(bucket_name, gold_directory, live_directory):
        from oc_congestion.cloud_store import sync
        return sync(bucket_name, gold_directory, live_directory)
    try:
        refresh_cloud(os.environ["PEMS_BUCKET"], str(root), str(live))
    except Exception:
        st.error("Cloud results are not available yet. The verified historical run must finish before serving.")
        st.stop()
st.title("Recurring freeway congestion in Orange County")
st.write(
    "A screening tool for transportation planners and operations staff. Rankings identify monitored sections to investigate. They do not establish congestion causes or justify road expansion."
)


@st.cache_data(ttl=30)
def read_tables(directory):
    candidates = [
        Path(directory),
        Path("examples/final"),
        Path("examples/year_2023"),
        Path("examples/revised_pilot"),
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
        daily = None
        for name in ["station_day.parquet", "section_day_top10.parquet"]:
            if (p / name).exists():
                daily = pd.read_parquet(p / name)
                break
        return rankings, daily, str(p)
    raise FileNotFoundError("No analytical results or committed example found")


rank, daily, active_directory = read_tables(str(root))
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
    + "Live closure context is a separate, current source."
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
        if daily is not None:
            d = daily[daily[identity].eq(sid)].copy()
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
    st.write(
        "An interval is usable when observed lane points are at least 80%, speed is between 0 and 100 mph, and flow is nonnegative. An eligible day needs at least 90% usable intervals. Missing or unusable intervals break episodes."
    )
    for name, label in [
        ("eda_report.json", "Data profile"),
        ("verification.json", "Independent calculation checks"),
        ("run.json", "Analysis coverage"),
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
        "Current Caltrans lane-closure reports. A matching freeway/direction gives corridor context only. These current closures cannot explain historical congestion."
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
            st.json(json.loads(pems_path.read_text()))
    p = live / "latest.json"
    if p.exists() and json.loads(p.read_text()):
        closures = pd.DataFrame(json.loads(p.read_text()))
        age = (
            time.time()
            - closures.get("seen_in_snapshot_epoch", closures.fetched_epoch).max()
        )
        st.caption(
            f"Snapshot collected {age/60:.0f} minutes ago. Refresh results after the collector processes a new snapshot."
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
