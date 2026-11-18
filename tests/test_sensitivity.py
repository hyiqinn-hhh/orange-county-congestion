import json
import pandas as pd
from oc_congestion.sensitivity import run


def test_thresholds_change_episode_duration_without_changing_coverage(tmp_path):
    (tmp_path / "traffic_5min").mkdir()
    dates = pd.date_range("2023-01-02", periods=6, freq="5min")
    pd.DataFrame(
        {
            "timestamp_local": dates,
            "date": [dates[0].date()] * 6,
            "station_version_id": ["v"] * 6,
            "speed": [35] * 3 + [34] * 3,
            "flow": [100] * 6,
            "percent_observed": [100] * 6,
            "usable": [True] * 6,
        }
    ).to_parquet(tmp_path / "traffic_5min/part.parquet", index=False)
    pd.DataFrame(
        {
            "station_version_id": ["v"],
            "section_id": ["s"],
            "station_id": [1],
            "date": [dates[0].date()],
            "dst_excluded": [False],
        }
    ).to_parquet(tmp_path / "station_day.parquet", index=False)
    pd.DataFrame(
        {
            "section_id": ["s"],
            "eligible_days": [1],
            "congested_days": [1],
            "recurrence": [1.0],
            "mean_episode_min": [15.0],
        }
    ).to_parquet(tmp_path / "rankings.parquet", index=False)
    (tmp_path / "config.json").write_text(
        json.dumps({"start": "2023-01-02", "end": "2023-01-02", "daily_coverage": 0.01})
    )
    report = run(tmp_path)
    scenarios = {r["scenario"]: r for r in report["scenarios"]}
    assert report["baseline_matches_spark"]
    assert scenarios["speed_30"]["mean_section_episode_min"] == 0
    assert scenarios["speed_40"]["mean_section_episode_min"] == 30
    assert scenarios["duration_20"]["mean_section_episode_min"] == 0
    assert all(r["eligible_sections"] == 1 for r in scenarios.values())
