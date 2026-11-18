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
c.metric("Historical window", f"{start} – {end}")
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
        if "mean_episode_count" in row and "mean_congested_flow" in row:
            duration, frequency, passages = st.columns(3)
            duration.metric(
                "Episode minutes per eligible day", f"{row.mean_episode_min:.1f}"
            )
            frequency.metric(
                "Episodes per eligible day", f"{row.mean_episode_count:.2f}"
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
            plotted = d.set_index("date")[["episode_minutes"]].copy()
            plotted.loc[~d.set_index("date").eligible, "episode_minutes"] = float("nan")
            st.bar_chart(plotted.rename(columns={"episode_minutes": "Episode minutes"}))
            st.caption(
                "Days failing the observation requirement are gaps, not zero-congestion days."
            )
            st.dataframe(
                d[
                    [
                        "date",
                        "coverage",
                        "eligible",
                        "episodes",
                        "episode_minutes",
                        "congested_flow",
                    ]
                ],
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
    for name in [
        "eda_report.json",
        "verification.json",
        "run.json",
        "atlas_verification.json",
        "sensitivity_report.json",
    ]:
        p = root / name
        if p.exists():
            with st.expander(name):
                st.json(json.loads(p.read_text()))
    st.warning(
        "Excluded stations are not necessarily uncongested. These observations cannot answer the question reliably for those sections."
    )
with tabs[3]:
    st.write(
        "Current Caltrans lane-closure reports. A matching freeway/direction gives corridor context only. These current closures cannot explain historical congestion."
    )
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
            ],
            hide_index=True,
            use_container_width=True,
        )
        st.caption(
            "scheduled_window means the planned time window is open; it does not confirm that crews started work. Source timestamps are record modification times. Collection time and source time remain separate."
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
            ],
            hide_index=True,
        )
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
            st.line_chart(
                comparison.set_index("year")[["mean_episode_min"]].rename(
                    columns={"mean_episode_min": "Minutes per eligible weekday"}
                )
            )
            st.dataframe(comparison, hide_index=True)
        else:
            st.info("No common cohort meets the coverage requirements in every year.")
    else:
        st.info("Run the full-history analysis and EDA to compare years.")
