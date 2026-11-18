"""Independently reconstruct quality and episodes from persisted source fields."""
import json
import math
from pathlib import Path
import duckdb

def run(output):
    root=Path(output).resolve();config=json.loads((root/"config.json").read_text())
    con=duckdb.connect();con.execute("SET memory_limit='1GB'");con.execute('SET threads=2')
    paths={"traffic":str(root/"traffic_5min/**/*.parquet"),"station_day":str(root/"station_day.parquet"),"spark_episodes":str(root/"episodes.parquet")}
    for name,p in paths.items():con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{p.replace(chr(39),chr(39)*2)}')")
    quality_expression=f"coalesce(percent_observed BETWEEN {float(config['observed_threshold'])} AND 100 AND speed BETWEEN 0 AND 100 AND flow>=0 AND isfinite(flow),false)"
    flag_mismatches=con.execute(f'SELECT count(*) FROM traffic WHERE usable IS DISTINCT FROM ({quality_expression})').fetchone()[0]
    if flag_mismatches:raise AssertionError(f'{flag_mismatches} interval quality flag mismatches')
    con.execute('ALTER VIEW traffic RENAME TO persisted_traffic')
    con.execute(f'CREATE VIEW traffic AS SELECT * EXCLUDE(usable),({quality_expression}) AS usable FROM persisted_traffic')
    # Recompute from raw numeric fields, not the Spark 'usable' result.
    quality=con.execute('''SELECT station_version_id,date,count(*) FILTER(WHERE
      percent_observed BETWEEN ? AND 100 AND speed BETWEEN 0 AND 100
      AND flow>=0 AND isfinite(flow)) AS usable_intervals
      FROM traffic GROUP BY station_version_id,date''',[config['observed_threshold']]).df()
    con.register("sql_quality",quality)
    mismatch=con.execute('''SELECT count(*) FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      WHERE d.usable_intervals<>coalesce(q.usable_intervals,0)''').fetchone()[0]
    if mismatch:raise AssertionError(f"{mismatch} station-day quality mismatches")
    cutoff=math.ceil(288*config['daily_coverage'])
    eligible_mismatch=con.execute(f'''SELECT count(*) FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      WHERE d.eligible IS DISTINCT FROM (coalesce(q.usable_intervals,0)>={cutoff} AND NOT d.dst_excluded)''').fetchone()[0]
    if eligible_mismatch:raise AssertionError(f'{eligible_mismatch} daily eligibility mismatches')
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
    result.update(interval_quality_flag_mismatches=flag_mismatches,eligibility_mismatches=eligible_mismatch,episodes_use_independent_quality_flags=True)
    (root/"verification.json").write_text(json.dumps(result,indent=2));return result
