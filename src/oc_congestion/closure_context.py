"""Join closure starts to historical locations for operational investigation."""

import hashlib
import json
import math
from pathlib import Path
import time
import duckdb
import pandas as pd


def distance_miles(lat1, lon1, lat2, lon2):
    a = math.sin(math.radians(lat2-lat1)/2)**2 + math.cos(math.radians(lat1))*math.cos(math.radians(lat2))*math.sin(math.radians(lon2-lon1)/2)**2
    return 2*3958.7613*math.asin(math.sqrt(min(1, a)))


def join_context(closures, sections, radius_miles=1.0):
    if not 0 < radius_miles <= 2:
        raise ValueError("A proximity radius must be positive and at most two miles")
    # Repeated snapshots/revisions must not inflate closure counts.
    frame = pd.DataFrame(closures)
    if frame.empty:
        return pd.DataFrame()
    frame = frame.sort_values(["source_epoch", "fetched_epoch", "revision"], na_position="first").drop_duplicates("closure_key", keep="last")
    sql = (Path(__file__).resolve().parents[2] / "sql/analysis/06_closure_location_context.sql").read_text()
    con = duckdb.connect()
    try:
        con.register("closures", frame)
        con.register("sections", sections)
        result = con.execute(sql, {"radius_miles": radius_miles}).df()
    finally:
        con.close()
    return result


def run(output, snapshot, destination=None):
    root = Path(output)
    dest = Path(destination) if destination else root / "closure_context"
    dest.mkdir(parents=True, exist_ok=True)
    raw = json.loads(Path(snapshot).read_text())
    versions = pd.read_csv(root / "station_versions.csv")
    # Each physical location appears once; historical coverage gates are preserved.
    sections = versions.sort_values("valid_from").drop_duplicates("section_id", keep="last")
    rank = pd.read_csv(root / "rankings.csv")
    metrics = ["eligible_days", "congested_days", "recurrence", "mean_episode_min"]
    sections = sections.merge(rank[["section_id"]+metrics], on="section_id", how="left", validate="one_to_one")
    started = time.perf_counter()
    result = join_context(raw, sections)
    elapsed = time.perf_counter()-started
    result.to_csv(dest / "location_matches.csv", index=False)
    # A separate scalar implementation checks every returned distance and identity.
    errors = [abs(distance_miles(r.closure_latitude, r.closure_longitude, r.Latitude, r.Longitude)-r.distance_miles) for r in result.itertuples()]
    assert not errors or max(errors) < 1e-8
    unique = result[["closure_key", "section_id"]].drop_duplicates()
    assert len(unique) == len(result)
    latest = pd.DataFrame(raw).sort_values(["source_epoch","fetched_epoch","revision"],na_position="first").drop_duplicates("closure_key",keep="last")
    expected = set()
    for c in latest.to_dict("records"):
        if c["facility"] != "Mainline" or c["status"] in {"cancelled","ended"} or not c["coordinates_valid"]:
            continue
        for s in sections[sections.Fwy.eq(c["freeway"]) & sections.Dir.eq(c["direction"])].itertuples():
            if pd.notna(s.Latitude) and pd.notna(s.Longitude) and distance_miles(c["latitude"],c["longitude"],s.Latitude,s.Longitude) <= 1.0:
                expected.add((c["closure_key"],s.section_id))
    assert expected == set(unique.itertuples(index=False,name=None))
    config = json.loads((root / "config.json").read_text())
    report = {
        "question": "Which reported mainline closure starts are near historically monitored congestion locations?",
        "method": "Exact freeway and direction; great-circle distance at most 1 mile from reported closure start; one latest revision per closure key and one record per historical physical section",
        "radius_miles": 1.0,
        "historical_start": config["start"], "historical_end": config["end"],
        "snapshot_fetched_epoch": max(c.get("seen_in_snapshot_epoch", c["fetched_epoch"]) for c in raw),
        "source_reports": len(raw), "unique_closure_keys": len({c["closure_key"] for c in raw}),
        "matched_closures": int(result.closure_key.nunique()) if len(result) else 0,
        "matched_sections": int(result.section_id.nunique()) if len(result) else 0,
        "closure_section_pairs": len(result),
        "qualified_sections_near_closures": int(result.loc[result.recurrence.notna(), "section_id"].nunique()) if len(result) else 0,
        "macarthur_sr55": result[result.Name.str.contains("MACARTHUR", case=False) & result.freeway.eq(55)].to_dict("records") if len(result) else [],
        "sql_runtime_seconds": elapsed, "distance_max_absolute_error": max(errors, default=0),
        "unique_pairs_check": True,
        "independent_pair_set_check": True,
        "temporal_overlap_evaluation": "Not estimable: the closure snapshot is outside the 2022–2025 speed history. No same-date closure–episode association is claimed.",
        "interpretation": "Proximity identifies locations for operations review. A closure start is not the full work-zone footprint; nearby historical sections may have moved since the last metadata snapshot. Planned reports do not confirm active work or causation.",
        "input_sha256": {str(p.name): hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(snapshot), root/"station_versions.csv", root/"rankings.csv"]},
    }
    report["radius_sensitivity"] = []
    for radius in [0.25, 0.5, 1.0]:
        check = join_context(raw, sections, radius)
        report["radius_sensitivity"].append({"radius_miles": radius, "pairs": len(check),
            "sections": int(check.section_id.nunique()) if len(check) else 0,
            "closures": int(check.closure_key.nunique()) if len(check) else 0})
    sql_path = Path(__file__).resolve().parents[2] / "sql/analysis/06_closure_location_context.sql"
    report["sql_sha256"] = hashlib.sha256(sql_path.read_bytes()).hexdigest()
    report["query_environment"] = {"engine":"DuckDB", "version":duckdb.__version__, "execution":"local bounded snapshot join; not a distributed benchmark"}
    # JSON null means a historical section did not pass the period coverage gate.
    report["macarthur_sr55"] = json.loads(pd.DataFrame(report["macarthur_sr55"]).to_json(orient="records"))
    (dest / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False))
    return report


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="examples/final")
    parser.add_argument("--snapshot", default="examples/live/latest.json")
    args = parser.parse_args()
    print(json.dumps(run(args.output, args.snapshot), indent=2))
