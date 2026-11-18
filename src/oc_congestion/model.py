"""Time-split anomaly scoring, not a congestion-cause classifier.

IsolationForest learns station-day deviations from each station's earlier baseline.
Only eligible days enter. One held-out date never contributes to training baselines.
The threshold is a review workload choice, not a validated probability of failure.
"""

import json
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest


def run(output):
    out = Path(output)
    d = pd.read_parquet(out / "station_day.parquet")
    d = d[d.eligible].copy()
    d["date"] = pd.to_datetime(d.date)
    identity = "section_id" if "section_id" in d else "station_version_id"
    dates = sorted(d.date.unique())
    if len(dates) < 6:
        raise ValueError("At least six dates are required for a time-split model")
    holdout = dates[-1]
    train = d[d.date < holdout].copy()
    test = d[d.date == holdout].copy()
    features = ["episode_minutes", "longest_episode_min", "congested_flow"]
    med = train.groupby(identity)[features].median()
    counts = train.groupby(identity).size()
    med = med.loc[counts[counts >= 5].index]
    mad = train.merge(med.add_suffix("_baseline"), on=identity)
    for f in features:
        mad[f] = (mad[f] - mad[f + "_baseline"]).abs()
    scale = (
        mad.groupby(identity)[features]
        .median()
        .clip(
            lower=pd.Series(
                {
                    "episode_minutes": 15,
                    "longest_episode_min": 15,
                    "congested_flow": 1000,
                }
            ),
            axis=1,
        )
    )

    def design(frame):
        frame = frame[frame[identity].isin(med.index)].copy()
        # Align station-level baseline to repeated station-day rows without adding rows.
        z = frame.merge(med.add_suffix("_median"), on=identity).merge(
            scale.add_suffix("_scale"), on=identity
        )
        matrix = np.column_stack(
            [(z[f] - z[f + "_median"]) / z[f + "_scale"] for f in features]
        )
        if not np.isfinite(matrix).all():
            raise ValueError("Nonfinite model features")
        return z, matrix

    train_frame, X = design(train)
    test_frame, T = design(test)
    model = IsolationForest(
        n_estimators=200, random_state=32030, contamination=0.05, n_jobs=2
    )
    model.fit(X)
    score = -model.score_samples(T)
    threshold = float(np.quantile(-model.score_samples(X), 0.95))
    test_frame["anomaly_score"] = score
    test_frame["review_flag"] = score >= threshold
    test_frame["model"] = "IsolationForest"
    test_frame["trained_through"] = str(pd.Timestamp(dates[-2]).date())
    test_frame.sort_values("anomaly_score", ascending=False).to_csv(
        out / "model_scores.csv", index=False
    )
    report = {
        "model": "IsolationForest",
        "section_identity": identity,
        "features": features,
        "train_start": str(pd.Timestamp(dates[0]).date()),
        "train_end": str(pd.Timestamp(dates[-2]).date()),
        "test_date": str(pd.Timestamp(holdout).date()),
        "training_rows": len(X),
        "held_out_rows": len(T),
        "review_flags": int(test_frame.review_flag.sum()),
        "threshold": threshold,
        "chronological_split": True,
        "test_in_training": False,
        "ground_truth_labels_available": False,
        "interpretation": "An unusual station-day relative to an earlier station baseline. This does not identify incidents, causes, or a calibrated probability.",
        "checks": {
            "finite_scores": bool(np.isfinite(score).all()),
            "scores_reproducible_seed": 32030,
            "source_row_key_unique": bool(
                ~test_frame.duplicated([identity, "date"]).any()
            ),
        },
    }
    (out / "model_report.json").write_text(json.dumps(report, indent=2))
    return report
