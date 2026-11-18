import json
import pandas as pd
import pytest
from oc_congestion.profiles import build


def facts(tmp_path):
    (tmp_path / "config.json").write_text(
        json.dumps(
            {
                "start": "2023-01-31",
                "end": "2023-02-02",
                "rule_id": "test",
                "period_coverage": 0.6,
            }
        )
    )
    pd.DataFrame(
        [
            {
                "section_id": "A",
                "station_version_id": "1@2023-01-01",
                "station_id": 1,
                "valid_from": "2023-01-01",
                "valid_to": "9999-12-31",
                "Name": "Road",
                "Fwy": 5,
                "Dir": "N",
                "Abs_PM": 10,
                "Latitude": 33.7,
                "Longitude": -117.9,
            }
        ]
    ).to_csv(tmp_path / "station_versions.csv", index=False)
    d = pd.DataFrame(
        {
            "section_id": ["A"] * 3,
            "station_id": [1] * 3,
            "date": pd.to_datetime(["2023-01-31", "2023-02-01", "2023-02-02"]),
            "eligible": [True, False, True],
            "episodes": [1, 4, 0],
            "episode_minutes": [15, 120, 0],
            "congested_flow": [100.0, 9999.0, 0.0],
            "coverage": [1.0, 0.2, 0.95],
            "dst_excluded": [False] * 3,
        }
    )
    d.to_parquet(tmp_path / "station_day.parquet", index=False)
    return d


def test_monthly_arrays_preserve_eligible_day_denominator(tmp_path):
    facts(tmp_path)
    rows, identity = build(tmp_path)
    assert identity == "section_id" and len(rows) == 1
    r = rows[0]
    assert r["months"] == ["2023-01", "2023-02"]
    assert r["metadata_supported_days"] == [1, 2]
    assert r["eligible_days"] == [1, 1] and r["congested_days"] == [1, 0]
    assert r["episode_minutes"] == [15, 0] and r["congested_flow"] == [100.0, 0.0]
    assert sum(r["congested_days"]) / sum(r["eligible_days"]) == 0.5
    assert sum(r["episode_minutes"]) / sum(r["eligible_days"]) == 7.5


def test_duplicate_daily_fact_cannot_inflate_a_profile(tmp_path):
    d = facts(tmp_path)
    pd.concat([d, d.iloc[:1]]).to_parquet(tmp_path / "station_day.parquet", index=False)
    with pytest.raises(ValueError, match="Duplicate section/date"):
        build(tmp_path)
