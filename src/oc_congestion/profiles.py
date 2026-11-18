"""Compact section documents for the free Atlas tier.

One document holds a section's chronological monthly series. Named metric arrays
share the same month index, avoiding repeated period/section keys on every day.
The full interval and daily facts remain in Parquet.
"""

import json
from pathlib import Path
import pandas as pd

METRICS = [
    "metadata_supported_days",
    "eligible_days",
    "congested_days",
    "episode_count",
    "episode_minutes",
    "congested_flow",
    "coverage_sum",
]


def build(output, run_id=None):
    root = Path(output)
    config = json.loads((root / "config.json").read_text())
    d = pd.read_parquet(root / "station_day.parquet")
    identity = "section_id" if "section_id" in d else "station_version_id"
    if d.duplicated([identity, "date"]).any():
        raise ValueError("Duplicate section/date in daily facts")
    d = d[~d.dst_excluded].copy()
    d["month"] = pd.to_datetime(d.date).dt.strftime("%Y-%m")
    d["metadata_supported_days"] = 1
    d["eligible_days"] = d.eligible.astype(int)
    d["congested_days"] = (d.eligible & d.episodes.gt(0)).astype(int)
    for field in ["episode_minutes", "congested_flow"]:
        d[field] = d[field].where(d.eligible, 0)
    d["episode_count"] = d.episodes.where(d.eligible, 0)
    d["coverage_sum"] = d.coverage.where(d.eligible, 0)
    monthly = (
        d.groupby([identity, "station_id", "month"], as_index=False)[METRICS]
        .sum()
        .sort_values([identity, "month"])
    )
    meta = pd.read_csv(root / "station_versions.csv")
    meta = (
        meta[(meta.valid_from <= config["end"]) & (meta.valid_to > config["start"])]
        .sort_values("valid_from")
        .drop_duplicates(identity, keep="last")
        .set_index(identity)
    )
    result = []
    for key, group in monthly.groupby(identity, sort=True):
        run_id = run_id or config["rule_id"]
        row = {
            "_id": f"{key}:{config['start']}:{config['end']}:{run_id}",
            "section_key": key,
            identity: key,
            "station_id": int(group.station_id.iloc[0]),
            "analysis_start": config["start"],
            "analysis_end": config["end"],
            "rule_id": config["rule_id"],
            "run_id": run_id,
            "profile_schema": "monthly-arrays-v1",
            "months": group.month.tolist(),
        }
        for metric in METRICS:
            row[metric] = group[metric].tolist()
        if key in meta.index:
            for name in ["Name", "Fwy", "Dir", "Abs_PM", "Latitude", "Longitude"]:
                value = meta.loc[key, name]
                if pd.notna(value):
                    row[name] = value.item() if hasattr(value, "item") else value
        if any(len(row[m]) != len(row["months"]) for m in METRICS):
            raise AssertionError("Misaligned monthly arrays")
        result.append(row)
    monthly.to_parquet(root / "section_month.parquet", index=False)
    return result, identity


def pipeline(config):
    from .domain import Rules, calendar_days, transition_day

    rules = Rules(
        **{k: v for k, v in config.items() if k in Rules.__dataclass_fields__}
    )
    expected = sum(not transition_day(d) for d in calendar_days(rules))
    selector = {
        "rule_id": config["rule_id"],
        "analysis_start": config["start"],
        "analysis_end": config["end"],
    }
    if config.get("mongo_run_id"):
        selector["run_id"] = config["mongo_run_id"]
    return [
        {"$match": selector},
        {
            "$project": {
                "_id": "$section_key",
                "eligible_days": {"$sum": "$eligible_days"},
                "congested_days": {"$sum": "$congested_days"},
                "sum_minutes": {"$sum": "$episode_minutes"},
                "expected_days": {"$literal": expected},
            }
        },
        {
            "$match": {
                "eligible_days": {"$gt": 0},
                "$expr": {
                    "$gte": [
                        "$eligible_days",
                        {
                            "$ceil": {
                                "$multiply": [
                                    "$expected_days",
                                    config["period_coverage"],
                                ]
                            }
                        },
                    ]
                },
            }
        },
        {
            "$set": {
                "recurrence": {"$divide": ["$congested_days", "$eligible_days"]},
                "mean_episode_min": {"$divide": ["$sum_minutes", "$eligible_days"]},
            }
        },
        {"$sort": {"recurrence": -1, "mean_episode_min": -1, "_id": 1}},
    ]
