"""Reconcile the analytical population and summarize full-history robustness."""

import hashlib
import json
from pathlib import Path
import pandas as pd


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def build(output):
    root = Path(output)
    manifest = json.loads((root / "manifest.json").read_text())
    run = json.loads((root / "run.json").read_text())
    profile = json.loads((root / "eda_report.json").read_text())["shape_and_quality"]
    config = json.loads((root / "config.json").read_text())
    counts = [
        ("1. Raw source archive", sum(r["source_rows"] for r in manifest)),
        ("2. Mainline source records", sum(r["rows_by_station_type"].get("ML", 0) for r in manifest)),
        ("3. After source-date audit", sum(r["mainline_rows"] for r in manifest)),
        ("4. After metadata reconciliation", run["mainline_rows"]),
        ("5. Usable analytical intervals", profile["usable"]),
    ]
    assert counts[0][1] == run["source_rows"]
    assert counts[3][1] == profile["records"]
    assert all(a[1] >= b[1] for a, b in zip(counts, counts[1:]))
    funnel = pd.DataFrame(counts, columns=["stage", "records"])
    funnel["excluded_at_stage"] = [0] + [a[1] - b[1] for a, b in zip(counts, counts[1:])]
    funnel["share_of_source"] = funnel.records / counts[0][1]
    funnel.to_csv(root / "population_funnel.csv", index=False)
    reconciliation = {
        "analysis_start": config["start"], "analysis_end": config["end"],
        "source_files": len(manifest), "compressed_bytes": sum(r["bytes"] for r in manifest),
        "stages": funnel.to_dict("records"),
        "quality_rule": "80–100% observed lane points; finite speed 0–100 mph; finite nonnegative flow",
        "quality_exclusions": counts[3][1] - counts[4][1],
        "zero_observed_exclusions": profile["zero_observed"],
        "other_quality_exclusions": counts[3][1] - counts[4][1] - profile["zero_observed"],
        "off_date_mainline": counts[1][1] - counts[2][1],
        "metadata_exclusions": counts[2][1] - counts[3][1],
        "unmatched_metadata": run["metadata_unmatched_rows"],
        "version_wide_conflict_exclusions": counts[2][1] - counts[3][1] - run["metadata_unmatched_rows"],
        "interpretation": f"The final interval population precedes daily and period coverage gates; {run['eligible_sections']} sections qualify for the historical ranking.",
        "input_sha256": {n: digest(root / n) for n in ["manifest.json", "run.json", "eda_report.json", "config.json"]},
    }
    (root / "population_funnel.json").write_text(json.dumps(reconciliation, indent=2))
    ranks = pd.read_csv(root / "sensitivity_rankings.csv")
    locations = pd.read_csv(root / "rankings.csv")
    report = json.loads((root / "sensitivity_report.json").read_text())
    base = ranks[ranks.scenario.eq("baseline")]
    changed = ranks[ranks.scenario.eq("speed_40")]
    comparison = base[["section_id", "rank", "recurrence", "mean_episode_min"]].merge(
        changed[["section_id", "rank", "recurrence", "mean_episode_min"]],
        on="section_id", how="outer", suffixes=("_35", "_40"), validate="one_to_one")
    comparison = comparison.merge(locations[["section_id", "station_id", "Name", "Fwy", "Dir"]], on="section_id", validate="one_to_one")
    comparison["rank_change"] = comparison.rank_35 - comparison.rank_40
    comparison["top10_35"] = comparison.rank_35.le(10)
    comparison["top10_40"] = comparison.rank_40.le(10)
    comparison.sort_values("rank_35").to_csv(root / "sensitivity_35_40.csv", index=False)
    scenarios = {r["scenario"]: r for r in report["scenarios"]}
    assert len(base) == run["eligible_sections"]
    assert set(base.section_id) == set(locations.section_id)
    for metric in ["eligible_days", "congested_days", "recurrence", "mean_episode_min"]:
        check = base.merge(locations, on="section_id", suffixes=("_sql", "_spark"))
        assert (check[metric+"_sql"] - check[metric+"_spark"]).abs().le(1e-8).all()
    summary = {
        "analysis_start": config["start"], "analysis_end": config["end"],
        "source_files": len(manifest), "source_records": run["source_rows"],
        "matched_mainline_records": run["mainline_rows"],
        "spark_application_id": run["spark_application_id"],
        "scope": "Full 2022–2025 available weekday history; independent reconstruction from numeric silver fields",
        "baseline_rechecked_against_saved_spark": True,
        "shared_top10_35_40": int((comparison.top10_35 & comparison.top10_40).sum()),
        "mean_section_minutes_35": scenarios["baseline"]["mean_section_episode_min"],
        "mean_section_minutes_40": scenarios["speed_40"]["mean_section_episode_min"],
        "mean_burden_change_percent": 100 * (scenarios["speed_40"]["mean_section_episode_min"] / scenarios["baseline"]["mean_section_episode_min"] - 1),
        "leaves_top10": comparison[comparison.top10_35 & ~comparison.top10_40].to_dict("records"),
        "enters_top10": comparison[~comparison.top10_35 & comparison.top10_40].to_dict("records"),
        "interpretation": "Top-ten membership is comparatively stable at 40 mph, but measured congestion duration is sensitive to the speed definition. These are equal-weight section means, not traveler delay.",
        "input_sha256": {n: digest(root / n) for n in ["sensitivity_rankings.csv", "sensitivity_report.json", "rankings.csv", "config.json", "manifest.json"]},
    }
    (root / "sensitivity_scope.json").write_text(json.dumps(summary, indent=2, allow_nan=False))
    return {"funnel": reconciliation, "sensitivity": summary}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="examples/final")
    args = parser.parse_args()
    build(args.output)
