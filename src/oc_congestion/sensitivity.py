"""Recalculate rankings after changing one measurement choice at a time."""

import json
import math
from pathlib import Path
import duckdb
import pandas as pd
from .domain import Rules, calendar_days, transition_day


def run(output):
    root = Path(output).resolve()
    config = json.loads((root / "config.json").read_text())
    rules = Rules(
        **{k: v for k, v in config.items() if k in Rules.__dataclass_fields__}
    )
    expected = sum(not transition_day(d) for d in calendar_days(rules))
    required = math.ceil(expected * rules.period_coverage)
    baseline = pd.read_parquet(root / "rankings.parquet")
    identity = "section_id" if "section_id" in baseline else "station_version_id"
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute("SET threads=2")
    for name, relative in [
        ("source", "traffic_5min/**/*.parquet"),
        ("days", "station_day.parquet"),
    ]:
        path = str(root / relative).replace("'", "''")
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
    episode_sql = (
        Path(__file__).resolve().parents[2] / "sql/verify_episodes.sql"
    ).read_text()
    scenarios = [
        (
            "baseline",
            rules.speed_threshold,
            rules.observed_threshold,
            rules.minimum_episode_minutes,
        ),
        ("speed_30", 30, rules.observed_threshold, rules.minimum_episode_minutes),
        ("speed_40", 40, rules.observed_threshold, rules.minimum_episode_minutes),
        ("observed_90", rules.speed_threshold, 90, rules.minimum_episode_minutes),
        ("duration_20", rules.speed_threshold, rules.observed_threshold, 20),
    ]
    results, reports = [], []
    baseline_top = set(baseline.head(10)[identity])
    for name, speed, observed, duration in scenarios:
        con.execute(f"""CREATE OR REPLACE VIEW traffic AS SELECT *,
            coalesce(percent_observed BETWEEN {float(observed)} AND 100
            AND speed BETWEEN 0 AND 100 AND flow>=0 AND isfinite(flow),false) AS screened
            FROM source""")
        # The shared independent SQL refers to usable, so replace that persisted flag.
        con.execute(
            "CREATE OR REPLACE VIEW source_screen AS SELECT * EXCLUDE(usable), screened AS usable FROM traffic"
        )
        episodes = con.execute(
            episode_sql.replace("FROM traffic ", "FROM source_screen "),
            {"speed_threshold": speed, "minimum_episode_minutes": duration},
        ).df()
        con.register("calculated_episodes", episodes)
        daily = con.execute(f"""WITH quality AS (
            SELECT station_version_id,date,count(*) FILTER(WHERE screened) AS usable_count
            FROM traffic GROUP BY 1,2
        ), episodes AS (
            SELECT station_version_id,date,count(*) AS n,sum(duration_min) AS minutes
            FROM calculated_episodes GROUP BY 1,2
        ) SELECT d.{identity},d.station_id,d.date,
            coalesce(q.usable_count,0)>={math.ceil(288*rules.daily_coverage)} AND NOT d.dst_excluded AS eligible,
            coalesce(e.n,0) AS episodes,coalesce(e.minutes,0) AS minutes
        FROM days d LEFT JOIN quality q USING(station_version_id,date)
        LEFT JOIN episodes e USING(station_version_id,date)""").df()
        con.register("calculated_days", daily)
        ranking = con.execute(
            f"""SELECT {identity},station_id,count(*) AS eligible_days,
            count(*) FILTER(WHERE episodes>0) AS congested_days,
            avg(CASE WHEN episodes>0 THEN 1.0 ELSE 0.0 END) AS recurrence,
            avg(minutes) AS mean_episode_min
            FROM calculated_days WHERE eligible GROUP BY 1,2 HAVING count(*)>={required}
            ORDER BY recurrence DESC,mean_episode_min DESC,station_id,{identity}"""
        ).df()
        if name == "baseline":
            checked = baseline[
                [
                    identity,
                    "eligible_days",
                    "congested_days",
                    "recurrence",
                    "mean_episode_min",
                ]
            ].merge(
                ranking,
                on=identity,
                how="outer",
                suffixes=("_spark", "_sql"),
                indicator=True,
            )
            if not checked["_merge"].eq("both").all():
                raise AssertionError("Sensitivity baseline cohort differs from Spark")
            for metric in [
                "eligible_days",
                "congested_days",
                "recurrence",
                "mean_episode_min",
            ]:
                if (
                    not (checked[f"{metric}_spark"] - checked[f"{metric}_sql"])
                    .abs()
                    .le(1e-8)
                    .all()
                ):
                    raise AssertionError(f"Sensitivity baseline differs on {metric}")
        ranking["scenario"] = name
        ranking["rank"] = range(1, len(ranking) + 1)
        results.append(ranking)
        reports.append(
            {
                "scenario": name,
                "speed_mph": speed,
                "observed_percent": observed,
                "minimum_episode_minutes": duration,
                "eligible_sections": len(ranking),
                "top_10_shared_with_baseline": len(
                    set(ranking.head(10)[identity]) & baseline_top
                ),
                "mean_section_recurrence": (
                    None if ranking.empty else float(ranking.recurrence.mean())
                ),
                "mean_section_episode_min": (
                    None if ranking.empty else float(ranking.mean_episode_min.mean())
                ),
            }
        )
    pd.concat(results, ignore_index=True).to_csv(
        root / "sensitivity_rankings.csv", index=False
    )
    report = {
        "method": "Independent DuckDB reconstruction from numeric fields. One choice changes per scenario. Coverage rules and the full calendar denominator stay fixed.",
        "baseline_matches_spark": True,
        "analysis_start": rules.start,
        "analysis_end": rules.end,
        "input_scope": "All available silver intervals for the configured analysis period",
        "scenarios": reports,
    }
    (root / "sensitivity_report.json").write_text(json.dumps(report, indent=2))
    con.close()
    return report
