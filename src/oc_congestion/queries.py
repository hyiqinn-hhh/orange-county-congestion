"""Five reproducible analytical queries with independent result checks."""
import hashlib
import json
import math
import time
from pathlib import Path
import duckdb
import pandas as pd
from .domain import Rules, calendar_days, transition_day
from .trends import matched_annual


def run(output, destination=None):
    root = Path(output).resolve()
    dest = Path(destination) if destination else root / "queries"
    dest.mkdir(parents=True, exist_ok=True)
    config = json.loads((root / "config.json").read_text())
    rules = Rules(**{k:v for k,v in config.items() if k in Rules.__dataclass_fields__})
    expected = [d for d in calendar_days(rules) if not transition_day(d)]
    rank = pd.read_parquet(root / "rankings.parquet")
    top = rank.sort_values(["recurrence","mean_episode_min","station_id","section_id"],ascending=[False,False,True,True]).iloc[0]
    daily = pd.read_parquet(root / "station_day.parquet")
    e = pd.read_parquet(root / "episodes.parquet")
    chosen = e[e.section_id.eq(top.section_id) & e.date.isin(daily[daily.eligible].date)].sort_values("start").iloc[0]
    # Select only the source date used in Q2. Other queries use bounded gold tables.
    day = str(pd.Timestamp(chosen.date).date())
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute("SET threads=2")
    for name, file in [("station_days","station_day.parquet"),("episodes","episodes.parquet"),("sensitivity","sensitivity_rankings.csv"),("metadata","station_versions.csv")]:
        p = str(root / file).replace("'","''")
        reader = "read_csv_auto" if file.endswith("csv") else "read_parquet"
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM {reader}('{p}')")
    versions = root / "traffic_5min" / f"date={day}"
    interval_path = str(versions / "*.parquet").replace("'", "''")
    con.execute(f"CREATE VIEW intervals AS SELECT * FROM read_parquet('{interval_path}',hive_partitioning=true)")
    # Restrict representative metadata to the requested period.
    con.execute("ALTER VIEW metadata RENAME TO all_metadata")
    con.execute(f"CREATE VIEW metadata AS SELECT * FROM all_metadata WHERE valid_from<=DATE '{rules.end}' AND valid_to>DATE '{rules.start}'")
    years = pd.Series([d.year for d in expected]).value_counts().rename_axis("year").reset_index(name="expected_days")
    con.register("expected_years",years)
    params = [
        {"required_days":math.ceil(len(expected)*rules.period_coverage)},
        {"station_id":int(top.station_id),"day":day,"observed":rules.observed_threshold,"speed":rules.speed_threshold,"minimum_minutes":rules.minimum_episode_minutes},
        {"section_id":top.section_id},
        {"period_coverage":rules.period_coverage},
        {},
    ]
    checks=[]
    for file, args in zip(sorted((Path(__file__).resolve().parents[2]/"sql/analysis").glob("*.sql")),params):
        sql=file.read_text(); started=time.perf_counter()
        result=con.execute(sql,args).df()
        elapsed=time.perf_counter()-started
        plan=con.execute("EXPLAIN ANALYZE "+sql,args).fetchall()
        (dest/(file.stem+".plan.txt")).write_text("\n".join(str(row[-1]) for row in plan))
        result.to_csv(dest/(file.stem+".csv"),index=False)
        if file.name.startswith("01"):
            checked=rank.merge(result,on="section_id",suffixes=("_spark","_sql"),how="outer",indicator=True)
            assert checked["_merge"].eq("both").all(), "Ranking cohort differs"
            for col in ["eligible_days","congested_days","recurrence","mean_episode_min","mean_coverage"]:
                assert (checked[col+"_spark"]-checked[col+"_sql"]).abs().le(1e-8).all(), col
            validation="All ranking cohort and metric values agree with Spark gold"
        elif file.name.startswith("02"):
            source=e[e.station_id.eq(top.station_id)&pd.to_datetime(e.date).eq(pd.Timestamp(day))]
            cols=["station_version_id","start","duration_min","flow_sum"]
            pd.testing.assert_frame_equal(result[cols].sort_values("start").reset_index(drop=True),source[cols].sort_values("start").reset_index(drop=True),check_dtype=False,atol=1e-6,rtol=0)
            validation="Every reconstructed episode on the selected station-day agrees with Spark"
        elif file.name.startswith("03"):
            selected=daily[daily.eligible & daily.section_id.eq(top.section_id)]
            assert abs(result.minutes_per_eligible_day.sum()-selected.episode_minutes.mean())<1e-8
            assert result.total_episode_minutes.sum()==selected.episode_minutes.sum()
            validation="Hourly minutes conserve all qualifying minutes and match the daily mean"
        elif file.name.startswith("04"):
            _, reference=matched_annual(daily,config)
            cols=["year","sections","eligible_section_days","mean_episode_min","mean_recurrence"]
            pd.testing.assert_frame_equal(result[cols],reference[cols],check_dtype=False,atol=1e-8,rtol=0)
            validation="All annual cohort values agree with independent pandas grouping"
        else:
            report=json.loads((root/"sensitivity_report.json").read_text())
            for s in report["scenarios"]:
                counts=result[result.scenario.eq(s["scenario"])].baseline_top10_retained.unique()
                assert len(counts)==1 and int(counts[0])==s["top_10_shared_with_baseline"]
            validation="Every scenario top-ten overlap agrees with the sensitivity report"
        checks.append({"query":file.name,"rows":len(result),"runtime_seconds":round(elapsed,6),"sql_sha256":hashlib.sha256(sql.encode()).hexdigest(),"parameters":args,"validation":validation,"passed":True})
    report={"source_run":json.loads((root/"run.json").read_text()),"query_count":len(checks),"all_passed":len(checks)==5 and all(x["passed"] for x in checks),"queries":checks,"performance_note":"Measured local wall time, two DuckDB threads; EXPLAIN ANALYZE files include a second execution. Q2 scans one date partition. Timings are not distributed benchmarks."}
    (dest/"verification.json").write_text(json.dumps(report,indent=2,default=str))
    con.close()
    return report
