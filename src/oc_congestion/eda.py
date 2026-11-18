"""Reproducible source profiling and publication-quality figures."""

import json
from pathlib import Path
import duckdb
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from .trends import matched_annual


def run(output):
    root = Path(output).resolve()
    fig = root / "figures"
    fig.mkdir(exist_ok=True)
    config = json.loads((root / "config.json").read_text())
    threshold = float(config["speed_threshold"])
    coverage = float(config["daily_coverage"])
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'")
    con.execute("SET threads=2")
    pattern = str(root / "traffic_5min/**/*.parquet").replace("'", "''")
    con.execute(f"CREATE VIEW traffic AS SELECT * FROM read_parquet('{pattern}')")
    shape = (
        con.execute(
            """SELECT count(*) AS records,count(DISTINCT station_id) AS stations,
      count(DISTINCT date) AS dates,count(*) FILTER(WHERE usable) AS usable,
      count(*) FILTER(WHERE percent_observed=0) AS zero_observed,
      count(*) FILTER(WHERE speed IS NULL OR NOT isfinite(speed)) AS missing_speed,
      count(*) FILTER(WHERE flow IS NULL OR NOT isfinite(flow)) AS missing_flow,
      count(*) FILTER(WHERE speed<0 OR speed>100) AS implausible_speed,
      count(*) FILTER(WHERE flow<0) AS negative_flow,
      count(*) FILTER(WHERE occupancy IS NULL OR NOT isfinite(occupancy)) AS missing_occupancy,
      count(*) FILTER(WHERE occupancy<0 OR occupancy>1) AS implausible_occupancy
      FROM traffic"""
        )
        .df()
        .iloc[0]
        .to_dict()
    )
    quantiles = con.execute(
        """SELECT CASE WHEN usable THEN 'quality screen passed' ELSE 'quality screen failed' END AS quality,
      count(*) AS n,approx_quantile(speed,[.01,.1,.5,.9,.99]) AS speed_quantiles,
      approx_quantile(flow,[.01,.1,.5,.9,.99]) AS flow_quantiles,
      approx_quantile(occupancy,[.01,.1,.5,.9,.99]) AS occupancy_quantiles
      FROM traffic GROUP BY usable"""
    ).df()
    quantiles.to_json(root / "distributions.json", orient="records", indent=2)
    histogram = con.execute(
        """SELECT floor(speed/5)*5 AS mph,count(*) FILTER(WHERE usable) AS usable,
      count(*) FILTER(WHERE NOT usable) AS unusable FROM traffic WHERE speed BETWEEN 0 AND 100 GROUP BY 1 ORDER BY 1"""
    ).df()
    histogram.rename(columns={"unusable": "excluded"}).to_csv(root / "speed_histogram.csv", index=False)
    con.execute("""SELECT year(timestamp_local) AS year, count(*) AS records,
        count(*) FILTER (WHERE usable) AS usable FROM traffic GROUP BY 1 ORDER BY 1""").df().to_csv(root / "quality_by_year.csv", index=False)
    hours = con.execute(
        f"""SELECT hour(timestamp_local) AS hour,count(*) FILTER(WHERE usable AND speed<{threshold})::DOUBLE/nullif(count(*) FILTER(WHERE usable),0) AS slow_share,
      count(*) FILTER(WHERE usable) AS usable FROM traffic GROUP BY 1 ORDER BY 1"""
    ).df()
    hours.to_csv(root / "hourly_profile.csv", index=False)
    days = pd.read_parquet(root / "station_day.parquet")
    rank = pd.read_parquet(root / "rankings.parquet")
    plt.rcParams.update(
        {
            "font.size": 11,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.dpi": 160,
        }
    )
    plots = []

    def save(name):
        plt.tight_layout()
        plt.savefig(fig / name, bbox_inches="tight")
        plt.close()
        plots.append(name)

    plt.figure(figsize=(9, 4))
    plt.bar(histogram.mph, histogram.usable, width=4, color="#177e89", label="Usable")
    plt.bar(
        histogram.mph,
        histogram.unusable,
        bottom=histogram.usable,
        width=4,
        color="#b7c2c8",
        label="Excluded by quality screen",
    )
    plt.xlabel("Speed (mph)")
    plt.ylabel("Five-minute records")
    plt.legend()
    save("speed_distribution.png")
    plt.figure(figsize=(9, 4))
    plt.hist(days.coverage, bins=20, color="#177e89")
    plt.axvline(
        coverage, color="#aa4925", linestyle="--", label="Daily coverage requirement"
    )
    plt.xlabel("Usable share of expected intervals")
    plt.ylabel("Station-days")
    plt.legend()
    save("coverage_distribution.png")
    plt.figure(figsize=(9, 4))
    plt.plot(hours.hour, hours.slow_share * 100, color="#177e89", marker="o")
    plt.xlabel("Hour in America/Los_Angeles")
    plt.ylabel(f"Usable intervals below {threshold:g} mph (%)")
    plt.xticks(range(0, 24, 2))
    save("time_of_day.png")
    top = rank.head(10).iloc[::-1]
    plt.figure(figsize=(9, 5))
    plt.barh(
        top.Name + " (" + top.station_id.astype(str) + ")",
        top.mean_episode_min,
        color="#177e89",
    )
    plt.xlabel("Mean minutes in qualifying episodes per eligible day")
    save("top_sections.png")
    plt.figure(figsize=(9, 4))
    plt.hist(rank.recurrence, bins=11, color="#177e89")
    plt.xlabel(
        "Eligible weekdays with at least one qualifying episode / eligible weekdays"
    )
    plt.ylabel("Eligible sections")
    save("recurrence_distribution.png")
    annual_detail, annual_summary = matched_annual(days, config)
    annual_detail.to_csv(root / "annual_matched_sections.csv", index=False)
    annual_summary.to_csv(root / "annual_matched_summary.csv", index=False)
    if len(annual_summary) > 1:
        plt.figure(figsize=(9, 4))
        plt.plot(
            annual_summary.year,
            annual_summary.mean_episode_min,
            color="#177e89",
            marker="o",
        )
        plt.xticks(annual_summary.year)
        plt.xlabel("Year; same coverage-qualified locations in each year")
        plt.ylabel("Mean episode minutes per eligible weekday")
        save("annual_matched_comparison.png")
    report = {
        "annual_comparison": {
            "cohort_sections": (
                int(annual_detail.section_id.nunique()) if len(annual_detail) else 0
            ),
            "weighting": "Equal weight per physical section; each must pass period coverage in every calendar year represented",
            "summary": annual_summary.to_dict(orient="records"),
        },
        "distribution_quantile_method": "DuckDB approximate t-digest quantiles; counts and ranking metrics are exact except the separately labeled Spark approximate median",
        "shape_and_quality": {k: int(v) for k, v in shape.items()},
        "eligible_station_days": int(days.eligible.sum()),
        "station_days_including_missing": len(days),
        "sections_eligible": len(rank),
        "sections_with_episode": int(rank.congested_days.gt(0).sum()),
        "sections_with_episode_every_eligible_day": int(
            rank.congested_days.eq(rank.eligible_days).sum()
        ),
        "figures": plots,
        "design_implications": [
            "Keep imputation separate from absent records.",
            "Use expected calendar days in recurrence eligibility.",
            "Report excluded sections as unknown, not uncongested.",
            "Treat speed and flow bounds as sensitivity choices.",
        ],
        "limitations": [
            "The observed-share field describes lane-point imputation, not a direct validation of speed.",
            "Findings apply to the executed dates in config.json; seasonal comparisons require comparable coverage.",
            "Station rankings may include multiple detectors on the same congestion corridor.",
        ],
    }
    (root / "eda_report.json").write_text(json.dumps(report, indent=2))
    return report
