"""Spark processing of newly landed PeMS daily files; no website retrieval."""
import json
import math
import os
from pathlib import Path
from .domain import Rules


def stream(root, metadata_dir):
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StructType,StructField,StringType
    from .batch import episodes, metadata_versions
    root=Path(root);(root/"bronze/traffic").mkdir(parents=True,exist_ok=True)
    rules=Rules(start="2020-01-01",end="2099-12-31",weekdays_only=False)
    spark=(SparkSession.builder.master(os.getenv("SPARK_MASTER","local[2]"))
        .appName("PeMSNewArrivals").config("spark.sql.session.timeZone","America/Los_Angeles")
        .config("spark.sql.timestampType","TIMESTAMP_NTZ").config("spark.sql.shuffle.partitions","2").getOrCreate())
    meta=metadata_versions(metadata_dir)
    cols=["station_id","station_version_id","section_id","valid_from","valid_to","Name","Fwy","Dir"]
    ms=spark.createDataFrame(meta[cols].astype({"valid_from":str,"valid_to":str}))
    schema=StructType([StructField(f"c{i}",StringType()) for i in range(12)])

    def sink(frame,batch_id):
        t=frame.select(F.to_timestamp("c0","MM/dd/yyyy HH:mm:ss").alias("timestamp_local"),F.col("c1").cast("int").alias("station_id"),F.col("c3").cast("int").alias("source_freeway"),F.col("c4").alias("source_direction"),F.col("c8").cast("double").alias("percent_observed"),F.col("c9").cast("double").alias("flow"),F.col("c11").cast("double").alias("speed")).withColumn("date",F.to_date("timestamp_local"))
        if t.filter("timestamp_local IS NULL OR station_id IS NULL").limit(1).count():raise ValueError("Invalid PeMS keys")
        if t.groupBy("station_id","timestamp_local").count().filter("count>1").limit(1).count():raise ValueError("Duplicate PeMS station/time")
        # Current station metadata may be older than the new arrival; surface its age.
        t=t.join(F.broadcast(ms),(t.station_id==ms.station_id)&(t.date>=F.to_date(ms.valid_from))&(t.date<F.to_date(ms.valid_to)),"left").drop(ms.station_id)
        unmatched=t.filter("station_version_id IS NULL").count()
        t=t.filter("station_version_id IS NOT NULL AND source_freeway=Fwy AND source_direction=Dir")
        # Transition-day local timestamps are ambiguous: fail for explicit review.
        from .domain import transition_day
        from datetime import date
        days=[str(x.date) for x in t.select("date").distinct().collect()]
        if any(transition_day(date.fromisoformat(day)) for day in days):raise ValueError("DST transition-day arrival needs review")
        t=t.withColumn("usable",F.coalesce(F.col("percent_observed").between(80,100)&F.col("speed").between(0,100)&(F.col("flow")>=0)&(F.col("flow")<float("inf"))&~F.isnan("flow"),F.lit(False)))
        e=episodes(t,rules)
        daily=t.groupBy("station_id","section_id","station_version_id","Name","Fwy","Dir","date").agg(F.count("*").alias("records"),F.sum(F.col("usable").cast("int")).alias("usable_intervals"))
        metrics=e.groupBy("section_id","date").agg(F.count("*").alias("episodes"),F.sum("duration_min").alias("episode_minutes"))
        daily=daily.join(metrics,["section_id","date"],"left").fillna(0).withColumn("eligible",F.col("usable_intervals")>=260)
        stage=root/"gold"/f"batch-{batch_id:08d}";stage.mkdir(parents=True,exist_ok=True)
        # A retried batch replaces its own deterministic output only.
        t.write.mode("overwrite").parquet(str(root/"silver"/f"batch-{batch_id:08d}"))
        daily.toPandas().to_parquet(stage/"station_day.parquet",index=False)
        e.toPandas().to_parquet(stage/"episodes.parquet",index=False)
        report={"batch_id":int(batch_id),"dates":days,"source":"newly landed PeMS daily files","metadata_latest":str(meta.valid_from.max()),"metadata_unmatched_rows":unmatched,"station_days":daily.count(),"episodes":e.count(),"spark_application_id":spark.sparkContext.applicationId}
        (stage/"run.json").write_text(json.dumps(report,indent=2))
        (root/"latest.json").write_text(json.dumps(report,indent=2))
    reader=spark.readStream.schema(schema).option("maxFilesPerTrigger",1).parquet(str(root/"bronze/traffic"))
    q=reader.writeStream.foreachBatch(sink).option("checkpointLocation",str(root/"checkpoint")).trigger(availableNow=True).start()
    try:q.awaitTermination()
    finally:spark.stop()
