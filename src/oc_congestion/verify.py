"""Independently reconstruct quality and episodes from persisted source fields."""
import json
from pathlib import Path
import duckdb

def run(output):
    root=Path(output).resolve();config=json.loads((root/"config.json").read_text())
    con=duckdb.connect()
    paths={"traffic":str(root/"traffic_5min/**/*.parquet"),"station_day":str(root/"station_day.parquet"),"spark_episodes":str(root/"episodes.parquet")}
    for name,p in paths.items():con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{p.replace(chr(39),chr(39)*2)}')")
    # Recompute from raw numeric fields, not the Spark 'usable' result.
    quality=con.execute('''SELECT station_version_id,date,count(*) FILTER(WHERE
      percent_observed BETWEEN ? AND 100 AND speed BETWEEN 0 AND 100
      AND flow>=0 AND isfinite(flow)) AS usable_intervals
      FROM traffic GROUP BY station_version_id,date''',[config['observed_threshold']]).df()
    con.register("sql_quality",quality)
    mismatch=con.execute('''SELECT count(*) FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      WHERE d.usable_intervals<>coalesce(q.usable_intervals,0)''').fetchone()[0]
    if mismatch:raise AssertionError(f"{mismatch} station-day quality mismatches")
    sql_path=Path(__file__).resolve().parents[2]/"sql/verify_episodes.sql"
    query=sql_path.read_text()
    reconstructed=con.execute(query,{"speed_threshold":config['speed_threshold'],"minimum_episode_minutes":config['minimum_episode_minutes']}).df()
    con.register("sql_episodes",reconstructed)
    mismatch_ep=con.execute('''SELECT count(*) FROM spark_episodes s FULL OUTER JOIN sql_episodes q
      USING(station_version_id,date,start)
      WHERE s.duration_min IS DISTINCT FROM q.duration_min OR abs(s.flow_sum-q.flow_sum)>0.000001
      OR s.station_version_id IS NULL OR q.station_version_id IS NULL''').fetchone()[0]
    if mismatch_ep:raise AssertionError(f"{mismatch_ep} episode mismatches")
    result={"daily_rows_checked":con.execute('SELECT count(*) FROM station_day').fetchone()[0],"episode_rows_checked":len(reconstructed),"daily_mismatches":mismatch,"episode_mismatches":mismatch_ep,"quality_from_numeric_fields":True}
    (root/"verification.json").write_text(json.dumps(result,indent=2));return result
