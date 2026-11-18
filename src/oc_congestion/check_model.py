"""Check held-out model inputs independently using DuckDB SQL."""

import json
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd


def run(output):
    root = Path(output).resolve()
    report = json.loads((root / "model_report.json").read_text())
    scores = pd.read_csv(root / "model_scores.csv")
    scores["date"] = pd.to_datetime(scores.date)
    con = duckdb.connect()
    path = str(root / "station_day.parquet").replace("'", "''")
    con.execute(f"CREATE VIEW days AS SELECT * FROM read_parquet('{path}')")
    con.register("scores", scores)
    identity = report.get("section_identity", "station_version_id")
    # The held-out day never appears in either the SQL median or MAD.
    query = """WITH baseline AS (
      SELECT station_version_id,median(episode_minutes) AS m,
      median(longest_episode_min) AS l,median(congested_flow) AS f
      FROM days WHERE eligible AND date < CAST(? AS DATE)
      GROUP BY station_version_id HAVING count(*)>=5
    ), scales AS (
      SELECT d.station_version_id,greatest(median(abs(d.episode_minutes-b.m)),15) AS ms,
      greatest(median(abs(d.longest_episode_min-b.l)),15) AS ls,
      greatest(median(abs(d.congested_flow-b.f)),1000) AS fs
      FROM days d JOIN baseline b USING(station_version_id)
      WHERE d.eligible AND d.date<CAST(? AS DATE) GROUP BY d.station_version_id
    ) SELECT s.station_version_id,s.date,
      abs(s.episode_minutes_median-b.m) AS median_error,
      abs(s.longest_episode_min_median-b.l) AS longest_median_error,
      abs(s.congested_flow_median-b.f) AS flow_median_error,
      abs(s.episode_minutes_scale-v.ms) AS scale_error,
      abs(s.longest_episode_min_scale-v.ls) AS longest_scale_error,
      abs(s.congested_flow_scale-v.fs) AS flow_scale_error,
      abs(s.episode_minutes-d.episode_minutes) AS source_error,
      abs(s.longest_episode_min-d.longest_episode_min) AS longest_source_error,
      abs(s.congested_flow-d.congested_flow) AS flow_source_error,
      d.eligible AS source_eligible
      FROM scores s JOIN baseline b USING(station_version_id)
      JOIN scales v USING(station_version_id)
      JOIN days d ON s.station_version_id=d.station_version_id AND s.date=d.date"""
    query = query.replace("station_version_id", identity)
    checked = con.execute(query, [report["test_date"]] * 2).df()
    error_cols = [c for c in checked if c.endswith("_error")]
    if (
        len(checked) != len(scores)
        or checked[error_cols].isna().any().any()
        or checked[error_cols].gt(1e-9).any().any()
        or not checked.source_eligible.all()
    ):
        raise AssertionError("Model input, baseline or eligibility mismatch")
    if not scores.date.eq(pd.Timestamp(report["test_date"])).all():
        raise AssertionError("Unexpected held-out date")
    if not scores.review_flag.eq(scores.anomaly_score.ge(report["threshold"])).all():
        raise AssertionError("Review threshold mismatch")
    if not np.isfinite(scores.anomaly_score).all():
        raise AssertionError("Nonfinite score")
    cases = scores.sort_values("anomaly_score", ascending=False).head(10)
    cases[
        [
            "station_id",
            "date",
            "episode_minutes",
            "episode_minutes_median",
            "longest_episode_min",
            "congested_flow",
            "anomaly_score",
            "review_flag",
        ]
    ].to_csv(root / "model_review_cases.csv", index=False)
    result = {
        "held_out_rows_checked": len(checked),
        "baseline_and_source_max_error": float(checked[error_cols].max().max()),
        "baseline_sql_excludes_test_date": True,
        "review_threshold_matches": True,
        "finite_scores": True,
        "ground_truth_accuracy_claimed": False,
    }
    (root / "model_validation.json").write_text(json.dumps(result, indent=2))
    return result
