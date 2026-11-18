"""Independently reconstruct quality and episodes from persisted source fields."""

import json
import math
from pathlib import Path
import duckdb
from .domain import Rules, calendar_days, transition_day


def run(output):
    root = Path(output).resolve()
    config = json.loads((root / "config.json").read_text())
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute("SET threads=2")
    paths = {
        "traffic": str(root / "traffic_5min/**/*.parquet"),
        "station_day": str(root / "station_day.parquet"),
        "spark_episodes": str(root / "episodes.parquet"),
    }
    for name, p in paths.items():
        con.execute(
            f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{p.replace(chr(39),chr(39)*2)}')"
        )
    quality_expression = f"coalesce(percent_observed BETWEEN {float(config['observed_threshold'])} AND 100 AND speed BETWEEN 0 AND 100 AND flow>=0 AND isfinite(flow),false)"
    flag_mismatches = con.execute(
        f"SELECT count(*) FROM traffic WHERE usable IS DISTINCT FROM ({quality_expression})"
    ).fetchone()[0]
    if flag_mismatches:
        raise AssertionError(f"{flag_mismatches} interval quality flag mismatches")
    con.execute("ALTER VIEW traffic RENAME TO persisted_traffic")
    con.execute(
        f"CREATE VIEW traffic AS SELECT * EXCLUDE(usable),({quality_expression}) AS usable FROM persisted_traffic"
    )
    # Recompute from raw numeric fields, not the Spark 'usable' result.
    quality = con.execute(
        """SELECT station_version_id,date,count(*) FILTER(WHERE
      percent_observed BETWEEN ? AND 100 AND speed BETWEEN 0 AND 100
      AND flow>=0 AND isfinite(flow)) AS usable_intervals
      FROM traffic GROUP BY station_version_id,date""",
        [config["observed_threshold"]],
    ).df()
    con.register("sql_quality", quality)
    mismatch = con.execute(
        """SELECT count(*) FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      WHERE d.usable_intervals<>coalesce(q.usable_intervals,0)"""
    ).fetchone()[0]
    if mismatch:
        raise AssertionError(f"{mismatch} station-day quality mismatches")
    cutoff = math.ceil(288 * config["daily_coverage"])
    eligible_mismatch = con.execute(
        f"""SELECT count(*) FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      WHERE d.eligible IS DISTINCT FROM (coalesce(q.usable_intervals,0)>={cutoff} AND NOT d.dst_excluded)"""
    ).fetchone()[0]
    if eligible_mismatch:
        raise AssertionError(f"{eligible_mismatch} daily eligibility mismatches")
    sql_path = Path(__file__).resolve().parents[2] / "sql/verify_episodes.sql"
    query = sql_path.read_text()
    reconstructed = con.execute(
        query,
        {
            "speed_threshold": config["speed_threshold"],
            "minimum_episode_minutes": config["minimum_episode_minutes"],
        },
    ).df()
    con.register("sql_episodes", reconstructed)
    mismatch_ep = con.execute(
        """SELECT count(*) FROM spark_episodes s FULL OUTER JOIN sql_episodes q
      USING(station_version_id,date,start)
      WHERE s.duration_min IS DISTINCT FROM q.duration_min OR abs(s.flow_sum-q.flow_sum)>0.000001
      OR s.station_version_id IS NULL OR q.station_version_id IS NULL"""
    ).fetchone()[0]
    if mismatch_ep:
        raise AssertionError(f"{mismatch_ep} episode mismatches")
    identity = (
        "section_id"
        if "section_id" in con.execute("DESCRIBE station_day").df().column_name.tolist()
        else "station_version_id"
    )
    rules = Rules(
        **{k: v for k, v in config.items() if k in Rules.__dataclass_fields__}
    )
    expected_days = sum(not transition_day(d) for d in calendar_days(rules))
    required = math.ceil(expected_days * config["period_coverage"])
    con.execute(
        f"""CREATE VIEW sql_daily AS SELECT d.{identity},
      coalesce(q.usable_intervals,0)/288.0 AS coverage,
      (coalesce(q.usable_intervals,0)>={cutoff} AND NOT d.dst_excluded) AS eligible,
      coalesce(e.episodes,0) AS episodes,coalesce(e.minutes,0) AS minutes,coalesce(e.flow,0) AS flow
      FROM station_day d LEFT JOIN sql_quality q USING(station_version_id,date)
      LEFT JOIN (SELECT station_version_id,date,count(*) AS episodes,sum(duration_min) AS minutes,sum(flow_sum) AS flow FROM sql_episodes GROUP BY 1,2) e USING(station_version_id,date)"""
    )
    con.execute(
        f"""CREATE TABLE sql_rankings AS SELECT {identity},
      count(*) FILTER(WHERE eligible) AS eligible_days,
      count(*) FILTER(WHERE eligible AND episodes>0) AS congested_days,
      avg(minutes) FILTER(WHERE eligible) AS mean_episode_min,
      avg(coverage) FILTER(WHERE eligible) AS mean_coverage,
      sum(flow) FILTER(WHERE eligible) AS congested_flow
      FROM sql_daily GROUP BY {identity} HAVING count(*) FILTER(WHERE eligible)>={required} AND count(*) FILTER(WHERE eligible)>0"""
    )
    rank_path = str(root / "rankings.parquet").replace("'", "''")
    con.execute(
        f"CREATE VIEW spark_rankings AS SELECT * FROM read_parquet('{rank_path}')"
    )
    period_mismatches = con.execute(
        f"""SELECT count(*) FROM spark_rankings s FULL JOIN sql_rankings q USING({identity})
      WHERE s.{identity} IS NULL OR q.{identity} IS NULL OR s.eligible_days<>q.eligible_days OR s.congested_days<>q.congested_days
      OR s.expected_days<>{expected_days} OR abs(s.recurrence-q.congested_days::DOUBLE/q.eligible_days)>1e-8
      OR abs(s.mean_episode_min-q.mean_episode_min)>1e-8 OR abs(s.mean_coverage-q.mean_coverage)>1e-8
      OR abs(s.congested_flow-q.congested_flow)>1e-6"""
    ).fetchone()[0]
    if period_mismatches:
        raise AssertionError(f"{period_mismatches} period ranking/cohort mismatches")
    result = {
        "daily_rows_checked": con.execute(
            "SELECT count(*) FROM station_day"
        ).fetchone()[0],
        "episode_rows_checked": len(reconstructed),
        "daily_mismatches": mismatch,
        "episode_mismatches": mismatch_ep,
        "quality_from_numeric_fields": True,
    }
    result.update(
        interval_quality_flag_mismatches=flag_mismatches,
        eligibility_mismatches=eligible_mismatch,
        episodes_use_independent_quality_flags=True,
    )
    result.update(
        period_sections_checked=con.execute(
            "SELECT count(*) FROM sql_rankings"
        ).fetchone()[0],
        period_mismatches=period_mismatches,
        section_identity=identity,
        expected_calendar_days=expected_days,
    )
    (root / "verification.json").write_text(json.dumps(result, indent=2))
    return result
