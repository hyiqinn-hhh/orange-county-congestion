"""Compare annual congestion on the same sufficiently observed locations."""

import pandas as pd


def matched_annual(days, config):
    if "section_id" not in days:
        return pd.DataFrame(), pd.DataFrame()
    calendar = pd.date_range(config["start"], config["end"])
    if config.get("weekdays_only", True):
        calendar = calendar[calendar.dayofweek < 5]
    expected = pd.Series(calendar.year).value_counts().sort_index()
    d = days.copy()
    d["year"] = pd.to_datetime(d.date).dt.year
    if d.duplicated(["section_id", "date"]).any():
        raise ValueError("Duplicate physical-section day in annual comparison")
    d = d[d.eligible].copy()
    d["congested_day"] = d.episodes.gt(0).astype(int)
    annual = (
        d.groupby(["section_id", "year"])
        .agg(
            eligible_days=("date", "size"),
            congested_days=("congested_day", "sum"),
            mean_episode_min=("episode_minutes", "mean"),
            mean_episode_count=("episodes", "mean"),
            mean_congested_flow=("congested_flow", "mean"),
        )
        .reset_index()
    )
    annual["expected_days"] = annual.year.map(expected)
    annual["coverage"] = annual.eligible_days / annual.expected_days
    annual["recurrence"] = annual.congested_days / annual.eligible_days
    qualified = annual[annual.coverage.ge(config["period_coverage"])]
    complete = qualified.groupby("section_id").year.nunique()
    cohort = complete[complete.eq(len(expected))].index
    matched = annual[annual.section_id.isin(cohort)].copy()
    summary = (
        matched.groupby("year")
        .agg(
            sections=("section_id", "nunique"),
            eligible_section_days=("eligible_days", "sum"),
            mean_recurrence=("recurrence", "mean"),
            mean_episode_min=("mean_episode_min", "mean"),
            mean_episode_count=("mean_episode_count", "mean"),
            mean_congested_flow=("mean_congested_flow", "mean"),
        )
        .reset_index()
    )
    return matched, summary
