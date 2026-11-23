"""Configurable Spark batch processing. Spark handles interval-level operations.
Only bounded station/day/episode summaries are collected for CSV and verification.
"""

import hashlib
import json
import math
import re
import time
from dataclasses import asdict
from pathlib import Path
import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType
from .domain import Rules, calendar_days, transition_day


def metadata_versions(directory):
    parts = []
    for p in sorted(Path(directory).glob("*.txt")):
        m = re.search(r"(20\d{2})[_-](\d{2})[_-](\d{2})", p.name)
        if not m:
            continue
        frame = pd.read_csv(p, sep="\t")
        if not {"ID", "Fwy", "Dir", "Type"}.issubset(frame.columns):
            continue
        if frame.ID.duplicated().any():
            raise ValueError(f"Duplicate station in {p.name}")
        frame["valid_from"] = "-".join(m.groups())
        frame["metadata_file"] = p.name
        parts.append(frame)
    if not parts:
        raise ValueError("No dated PeMS metadata files found")
    x = pd.concat(parts).sort_values(["ID", "valid_from"])
    if x.duplicated(["ID", "valid_from"]).any():
        raise ValueError("Duplicate station and snapshot date across metadata files")
    # Complete snapshots end prior validity even when an ID disappears.
    dates = sorted(x.valid_from.unique())
    ends = dict(zip(dates, dates[1:] + ["9999-12-31"]))
    x["valid_to"] = x.valid_from.map(ends)
    x = x[x.Type.eq("ML")].copy()
    x["station_id"] = x.ID.astype(int)
    x["station_version_id"] = x.station_id.astype(str) + "@" + x.valid_from

    def section_identity(row):
        pm = row.get("Abs_PM")
        if pd.notna(pm) and math.isfinite(float(pm)):
            point = f"PM{float(pm):.6f}"
        elif all(pd.notna(row.get(c)) for c in ["Latitude", "Longitude"]):
            point = f"XY{float(row.Latitude):.6f},{float(row.Longitude):.6f}"
        else:
            point = "unlocated@" + row.valid_from
        key = [int(row.ID), int(row.Fwy), str(row.Dir), point]
        return (
            str(int(row.ID))
            + ":"
            + hashlib.sha256(json.dumps(key).encode()).hexdigest()[:12]
        )

    x["section_id"] = x.apply(section_identity, axis=1)
    return x


def episodes(traffic, rules):
    slow = traffic.filter(F.col("usable") & (F.col("speed") < rules.speed_threshold))
    w = Window.partitionBy("station_version_id", "date").orderBy("timestamp_local")
    slow = slow.withColumn("previous", F.lag("timestamp_local").over(w))
    slow = slow.withColumn(
        "new_run",
        F.when(
            F.col("previous").isNull()
            | (F.expr("timestampdiff(SECOND,previous,timestamp_local)") != 300),
            1,
        ).otherwise(0),
    )
    slow = slow.withColumn("run_id", F.sum("new_run").over(w))
    e = slow.groupBy(
        "station_version_id", "section_id", "station_id", "date", "run_id"
    ).agg(
        F.min("timestamp_local").alias("start"),
        F.max("timestamp_local").alias("last_start"),
        F.count("*").alias("intervals"),
        F.sum("flow").alias("flow_sum"),
    )
    return (
        e.filter(F.col("intervals") >= rules.minimum_episode_minutes // 5)
        .withColumn("duration_min", F.col("intervals") * 5)
        .withColumn("end_exclusive", F.expr("last_start + INTERVAL 5 MINUTES"))
        .drop("run_id", "last_start")
    )


def run(raw_dir, metadata_dir, output, config, bronze_dir=None,
        bronze_data_uri=None, traffic_output=None):
    rules = Rules(**{k: v for k, v in config.items() if k in Rules.__dataclass_fields__})
    out = Path(output)
    if out.exists() and any(out.iterdir()):
        raise ValueError("Use a new empty output directory to preserve run provenance")
    out.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    days = list(calendar_days(rules))
    day_strings = {str(d) for d in days}
    manifest = []
    files = []
    for p in sorted(Path(raw_dir or ".").glob("*.txt.gz")) if not bronze_dir else []:
        m = re.search(r"(20\d{2})_(\d{2})_(\d{2})", p.name)
        if m and "-".join(m.groups()) in day_strings:
            files.append(str(p))
            manifest.append(
                {
                    "file": p.name,
                    "date": "-".join(m.groups()),
                    "bytes": p.stat().st_size,
                    "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                }
            )
    if bronze_dir:
        for p in sorted((Path(bronze_dir) / "audit").glob("*.json")):
            audit = json.loads(p.read_text())
            if audit["date"] in day_strings:
                landed = Path(bronze_dir) / "traffic" / f"{audit['date']}.parquet"
                if not bronze_data_uri and not landed.exists():
                    raise ValueError("Audit exists without landed data")
                files.append(f"{bronze_data_uri.rstrip(chr(47))}/{audit['date']}.parquet"
                             if bronze_data_uri else str(landed))
                manifest.append(audit)
    if not files:
        raise ValueError("No source files match the configured dates")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    (out / "config.json").write_text(
        json.dumps({**asdict(rules), "rule_id": rules.rule_id}, indent=2)
    )
    spark = (
        SparkSession.builder.master(rules.spark_master)
        .appName("OrangeCountyCongestion")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.session.timeZone", "America/Los_Angeles")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.shuffle.partitions", str(rules.shuffle_partitions))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw = (
            spark.read.parquet(*files)
            if bronze_dir
            else spark.read.schema(
                StructType([StructField(f"c{i}", StringType()) for i in range(52)])
            ).csv(files)
        )
        raw_rows = (
            sum(x["source_rows"] for x in manifest) if bronze_dir else raw.count()
        )
        traffic = raw.filter(F.col("c5") == "ML").select(
            F.to_timestamp("c0", "MM/dd/yyyy HH:mm:ss").alias("timestamp_local"),
            F.col("c1").cast("int").alias("station_id"),
            F.col("c3").cast("int").alias("source_freeway"),
            F.col("c4").alias("source_direction"),
            F.col("c6").cast("double").alias("length_miles"),
            F.col("c8").cast("double").alias("percent_observed"),
            F.col("c9").cast("double").alias("flow"),
            F.col("c10").cast("double").alias("occupancy"),
            F.col("c11").cast("double").alias("speed"),
        )
        if traffic.filter("timestamp_local IS NULL OR station_id IS NULL").count():
            raise ValueError("Unparseable mainline keys")
        traffic = traffic.withColumn("date", F.to_date("timestamp_local")).filter(
            F.col("date").cast("string").isin(sorted(day_strings))
        )
        dst = [str(d) for d in days if transition_day(d)]
        # Reject ambiguity conservatively rather than guessing fold=0/1.
        if dst:
            traffic = traffic.filter(~F.col("date").cast("string").isin(dst))
        if bronze_data_uri:
            from pyspark import StorageLevel
            traffic = traffic.persist(StorageLevel.DISK_ONLY)
        print("STAGE source_key_validation", flush=True)
        if (
            traffic.groupBy("station_id", "timestamp_local")
            .count()
            .filter("count>1")
            .limit(1)
            .count()
        ):
            raise ValueError("Duplicate station/time key outside DST exclusions")
        print("STAGE dated_metadata_join", flush=True)
        meta = metadata_versions(metadata_dir)
        cols = [
            "station_id",
            "station_version_id",
            "section_id",
            "valid_from",
            "valid_to",
            "Fwy",
            "Dir",
            "Name",
            "Latitude",
            "Longitude",
            "Abs_PM",
            "Length",
            "Lanes",
        ]
        for c in cols:
            if c not in meta:
                meta[c] = None
        meta.to_csv(out / "station_versions.csv", index=False)
        ms = spark.createDataFrame(
            meta[cols].fillna({"Name": ""}).astype({"valid_from": str, "valid_to": str})
        )
        traffic = traffic.join(
            F.broadcast(ms),
            (traffic.station_id == ms.station_id)
            & (traffic.date >= F.to_date(ms.valid_from))
            & (traffic.date < F.to_date(ms.valid_to)),
            "left",
        ).drop(ms.station_id)
        unmatched = traffic.filter("station_version_id IS NULL")
        unmatched_details = (
            unmatched.groupBy("station_id", "source_freeway", "source_direction")
            .agg(
                F.count("*").alias("records"),
                F.min("date").alias("first_date"),
                F.max("date").alias("last_date"),
            )
            .toPandas()
        )
        unmatched_details.to_csv(out / "metadata_unmatched.csv", index=False)
        unmatched_rows = int(unmatched_details.records.sum())
        traffic = traffic.filter("station_version_id IS NOT NULL")
        mismatched = traffic.filter(
            (F.col("source_freeway") != F.col("Fwy"))
            | (F.col("source_direction") != F.col("Dir"))
        )
        conflicts = mismatched.groupBy(
            "station_id",
            "station_version_id",
            "source_freeway",
            "source_direction",
            "Fwy",
            "Dir",
        ).agg(F.count("*").alias("records"))
        conflict_details = conflicts.toPandas()
        conflict_details.to_csv(out / "metadata_conflicts.csv", index=False)
        conflict_rows = int(conflict_details.records.sum())
        # A reused identifier does not establish that old coordinates still apply.
        if len(conflict_details):
            traffic = traffic.filter(
                ~F.col("station_version_id").isin(
                    conflict_details.station_version_id.unique().tolist()
                )
            )
        valid = (
            F.col("percent_observed").between(rules.observed_threshold, 100)
            & F.col("speed").between(0, 100)
            & (F.col("flow") >= 0)
            & (F.col("flow") < float("inf"))
            & ~F.isnan("flow")
        )
        traffic = traffic.withColumn(
            "usable", F.coalesce(valid, F.lit(False))
        ).withColumn("rule_id", F.lit(rules.rule_id))
        print("STAGE silver_write", flush=True)
        traffic.write.mode("error").partitionBy("date").parquet(
            traffic_output or str(out / "traffic_5min")
        )
        # Reuse the durable columnar stage rather than caching the full history
        # or repeatedly evaluating the source join for every downstream action.
        traffic = spark.read.parquet(traffic_output or str(out / "traffic_5min"))
        print("STAGE gold_episodes", flush=True)
        e = episodes(traffic, rules).cache()
        ds = (
            spark.createDataFrame(
                [(str(d), d in {x for x in days if transition_day(x)}) for d in days],
                "date_string string, dst_excluded boolean",
            )
            .withColumn("date", F.to_date("date_string"))
            .drop("date_string")
        )
        skeleton = (
            ms.crossJoin(ds)
            .filter(
                (F.col("date") >= F.to_date("valid_from"))
                & (F.col("date") < F.to_date("valid_to"))
            )
            .select(
                "station_id", "station_version_id", "section_id", "date", "dst_excluded"
            )
        )
        daily_counts = traffic.groupBy("station_version_id", "date").agg(
            F.count("*").alias("records"),
            F.sum(F.col("usable").cast("int")).alias("usable_intervals"),
            F.sum((F.col("percent_observed") == 0).cast("int")).alias(
                "zero_observed_intervals"
            ),
        )
        metrics = e.groupBy("station_version_id", "date").agg(
            F.count("*").alias("episodes"),
            F.sum("duration_min").alias("episode_minutes"),
            F.max("duration_min").alias("longest_episode_min"),
            F.sum("flow_sum").alias("congested_flow"),
        )
        daily = (
            skeleton.join(daily_counts, ["station_version_id", "date"], "left")
            .join(metrics, ["station_version_id", "date"], "left")
            .fillna(0)
            .withColumn("expected_intervals", F.lit(288))
            .withColumn("coverage", F.col("usable_intervals") / 288)
            .withColumn(
                "eligible",
                (F.col("usable_intervals") >= math.ceil(288 * rules.daily_coverage))
                & ~F.col("dst_excluded"),
            )
        )
        eligible = daily.filter("eligible")
        expected = (
            skeleton.filter(~F.col("dst_excluded"))
            .groupBy("section_id")
            .agg(
                F.count("*").alias("metadata_supported_days"),
                F.min("date").alias("operating_start"),
                F.max("date").alias("operating_end"),
                F.countDistinct("station_version_id").alias("metadata_versions_used"),
            )
            .withColumn("expected_days", F.lit(len(days) - len(dst)))
        )
        summary = eligible.groupBy("section_id", "station_id").agg(
            F.count("*").alias("eligible_days"),
            F.sum("episodes").alias("total_episodes"),
            F.avg("episodes").alias("mean_episode_count"),
            F.avg("congested_flow").alias("mean_congested_flow"),
            F.sum((F.col("episodes") > 0).cast("int")).alias("congested_days"),
            F.avg("episode_minutes").alias("mean_episode_min"),
            F.expr("percentile_approx(episode_minutes,0.5)").alias(
                "median_episode_min"
            ),
            F.avg("coverage").alias("mean_coverage"),
            F.sum("congested_flow").alias("congested_flow"),
        )
        representative = (
            ms.filter(
                (F.to_date("valid_from") <= F.lit(rules.end).cast("date"))
                & (F.to_date("valid_to") > F.lit(rules.start).cast("date"))
            )
            .withColumn(
                "_latest",
                F.row_number().over(
                    Window.partitionBy("section_id").orderBy(F.desc("valid_from"))
                ),
            )
            .filter("_latest=1")
            .drop("_latest", "station_id")
        )
        summary = (
            summary.join(expected, "section_id")
            .filter(
                F.col("eligible_days")
                >= F.ceil(F.col("expected_days") * rules.period_coverage)
            )
            .withColumn("recurrence", F.col("congested_days") / F.col("eligible_days"))
            .join(representative, "section_id")
            .orderBy(
                F.desc("recurrence"), F.desc("mean_episode_min"), F.asc("station_id")
            )
        )
        for name, frame in [
            ("station_day", daily),
            ("episodes", e),
            ("rankings", summary),
        ]:
            p = (
                frame.withColumn("rule_id", F.lit(rules.rule_id))
                .withColumn("analysis_start", F.lit(rules.start))
                .withColumn("analysis_end", F.lit(rules.end))
                .toPandas()
            )
            p.to_csv(out / f"{name}.csv", index=False)
            p.to_parquet(out / f"{name}.parquet", index=False)
        import socket
        task_hosts = sorted(set(traffic.select("station_id").rdd.mapPartitions(
            lambda rows: [socket.gethostname()] if next(rows, None) is not None else []
        ).collect()))
        audit = {
            "task_hosts": task_hosts,
            "source_rows": raw_rows,
            "mainline_rows": traffic.count(),
            "metadata_unmatched_rows": unmatched_rows,
            "metadata_conflict_rows": conflict_rows,
            "metadata_conflict_versions": int(
                conflict_details.station_version_id.nunique()
            ),
            "files": len(files),
            "expected_weekdays": len(days),
            "missing_source_dates": sorted(day_strings - {m["date"] for m in manifest}),
            "dst_excluded_dates": dst,
            "eligible_sections": summary.count(),
            "episodes": e.count(),
            "rule_id": rules.rule_id,
            "spark_version": spark.version,
            "spark_master": spark.sparkContext.master,
            "spark_application_id": spark.sparkContext.applicationId,
            "executor_status": spark.sparkContext._jsc.sc().getExecutorMemoryStatus().toString(),
            "traffic_uri": traffic_output or str(out / "traffic_5min"),
            "layers": {"bronze": bronze_data_uri or bronze_dir or raw_dir,
                       "silver": traffic_output or str(out / "traffic_5min"),
                       "gold": str(out)},
            "runtime_seconds": round(time.perf_counter() - started, 3),
        }
        (out / "run.json").write_text(json.dumps(audit, indent=2))
        return audit
    finally:
        spark.stop()
