"""Check frequency and flow after independent raw-field episode verification."""

import argparse
import json
from pathlib import Path
import duckdb

p = argparse.ArgumentParser()
p.add_argument("--output", required=True)
a = p.parse_args()
root = Path(a.output).resolve()
verified = json.loads((root / "verification.json").read_text())
for field in [
    "daily_mismatches",
    "episode_mismatches",
    "eligibility_mismatches",
    "period_mismatches",
]:
    if verified[field] != 0:
        raise AssertionError("Independent source checks must pass first")
con = duckdb.connect()
con.execute("SET memory_limit='512MB'")
con.execute("SET threads=2")
for view, filename in [
    ("episode_records", "episodes.parquet"),
    ("station_days", "station_day.parquet"),
    ("section_rankings", "rankings.parquet"),
]:
    path = str(root / filename).replace("'", "''")
    con.execute(f"CREATE VIEW {view} AS SELECT * FROM read_parquet('{path}')")
query = Path(__file__).resolve().parents[1] / "sql/check_derived_measures.sql"
row = con.execute(query.read_text()).fetchone()
result = {
    "daily_metric_mismatches": row[0],
    "section_metric_mismatches": row[1],
    "daily_rows_checked": con.execute("SELECT count(*) FROM station_days").fetchone()[
        0
    ],
    "sections_checked": con.execute("SELECT count(*) FROM section_rankings").fetchone()[
        0
    ],
    "measures": [
        "daily episode count",
        "daily minutes",
        "longest episode",
        "daily passages",
        "section episode frequency",
        "section mean passages",
    ],
    "prerequisite": "Every episode key, duration and flow total already matched independent raw-field SQL reconstruction.",
}
if any(row):
    raise AssertionError(json.dumps(result))
(root / "derived_measure_verification.json").write_text(json.dumps(result, indent=2))
print(json.dumps(result))
