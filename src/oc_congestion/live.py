"""Official Caltrans live closure context. No PeMS login or private cookie needed.
Collector honors a >=300-second interval. curl uses the host's trusted CA store.
Atomic inbox files feed Spark Structured Streaming. SQLite transactions make the
demo sink idempotent across foreachBatch retries and checkpoint restarts.
"""

from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
from collections import Counter

URL = "https://cwwp2.dot.ca.gov/data/d12/lcs/lcsStatusD12.json"


def number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError):
        return None


def truth(x):
    return str(x).lower() == "true"


def normalize(item, fetched_epoch):
    x = item["lcs"]
    loc = x["location"]
    b = loc["begin"]
    e = loc["end"]
    c = x["closure"]
    ts = c["closureTimestamp"]
    start = number(ts.get("closureStartEpoch"))
    end = number(ts.get("closureEndEpoch"))
    source = number(x.get("recordTimestamp", {}).get("recordEpoch"))
    route = b.get("beginRoute", "")
    m = re.fullmatch(r"(?:I|SR|US)-(\d+)", route)
    direction = {"North": "N", "South": "S", "East": "E", "West": "W"}.get(
        loc.get("travelFlowDirection")
    )
    identity = [
        c.get("closureID"),
        c.get("logNumber"),
        start,
        route,
        direction,
        b.get("beginPostmile"),
        e.get("endPostmile"),
    ]
    key = hashlib.sha256(
        json.dumps(identity, separators=(",", ":")).encode()
    ).hexdigest()[:24]
    cancelled = truth(c.get("code1022", {}).get("isCode1022"))
    ended = truth(c.get("code1098", {}).get("isCode1098"))
    active = truth(c.get("code1097", {}).get("isCode1097"))
    indefinite = truth(ts.get("isClosureEndIndefinite"))
    status = (
        "cancelled"
        if cancelled
        else (
            "ended"
            if ended
            else (
                "active_reported"
                if active
                else (
                    "upcoming"
                    if start is not None and start > fetched_epoch
                    else (
                        "scheduled_window"
                        if start is not None
                        and start <= fetched_epoch
                        and (indefinite or (end is not None and fetched_epoch < end))
                        else "expired_or_unknown"
                    )
                )
            )
        )
    )
    begin_lon = number(b.get("beginLongitude"))
    begin_lat = number(b.get("beginLatitude"))
    valid_coordinates = bool(
        begin_lat is not None
        and begin_lon is not None
        and 32 <= begin_lat <= 35
        and -119 <= begin_lon <= -116
    )
    # Identity and payload together preserve revisions even if source time repeats.
    revision = hashlib.sha256(json.dumps(x, sort_keys=True).encode()).hexdigest()
    return {
        "closure_key": key,
        "revision": revision,
        "source_epoch": source,
        "fetched_epoch": float(fetched_epoch),
        "source_age_sec": None if source is None else fetched_epoch - source,
        "fresh": source is not None and -300 <= fetched_epoch - source <= 900,
        "freeway": int(m.group(1)) if m else None,
        "direction": direction,
        "begin_name": b.get("beginLocationName"),
        "end_name": e.get("endLocationName"),
        "begin_postmile": number(b.get("beginPostmile")),
        "end_postmile": number(e.get("endPostmile")),
        "postmile_prefix": b.get("beginPostmilePrefix", ""),
        "latitude": begin_lat if valid_coordinates else None,
        "longitude": begin_lon if valid_coordinates else None,
        "coordinates_valid": valid_coordinates,
        "start_epoch": start,
        "end_epoch": end,
        "status": status,
        "facility": c.get("facility"),
        "work": c.get("typeOfWork"),
        "lanes_closed": c.get("lanesClosed"),
        "district": number(b.get("beginDistrict")),
    }


def fetch_once(root):
    root = Path(root)
    (root / "raw").mkdir(parents=True, exist_ok=True)
    (root / "inbox").mkdir(exist_ok=True)
    fetched = time.time()
    stamp = datetime.fromtimestamp(fetched, timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    tmp = root / "raw" / f".{stamp}.tmp"
    dest = root / "raw" / f"{stamp}.json"
    subprocess.run(
        [
            "curl",
            "--fail",
            "--silent",
            "--show-error",
            "--max-time",
            "45",
            "--proto",
            "=https",
            URL,
            "-o",
            str(tmp),
        ],
        check=True,
    )
    raw = json.loads(tmp.read_bytes())
    rows = []
    errors = []
    for i, item in enumerate(raw.get("data", [])):
        try:
            rows.append(normalize(item, fetched))
        except (KeyError, TypeError, ValueError) as ex:
            errors.append({"index": i, "error_type": type(ex).__name__})
    if not rows:
        raise ValueError("No valid closure records; schema may have changed")
    tmp.replace(dest)
    draft = root / "inbox" / f".{stamp}.tmp"
    target = root / "inbox" / f"{stamp}.jsonl"
    draft.write_text("".join(json.dumps(r, allow_nan=False) + "\n" for r in rows))
    draft.replace(target)
    report = {
        "source": URL,
        "fetched_utc": datetime.fromtimestamp(fetched, timezone.utc).isoformat(),
        "rows": len(rows),
        "quarantined": len(errors),
        "fresh_rows": sum(r["fresh"] for r in rows),
        "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
    }
    (root / "latest_fetch.json").write_text(json.dumps(report, indent=2))
    return report


def collect(root, polls=1, interval=300):
    if interval < 300:
        raise ValueError(
            "Do not poll more often than the published five-minute refresh"
        )
    for i in range(polls):
        try:
            result = fetch_once(root)
        except (subprocess.CalledProcessError, OSError, ValueError) as ex:
            result = {
                "source": URL,
                "poll_failed_utc": datetime.now(timezone.utc).isoformat(),
                "error_type": type(ex).__name__,
                "last_successful_snapshot_retained": True,
            }
            failure_log = Path(root) / "poll_failures.jsonl"
            failure_log.parent.mkdir(parents=True, exist_ok=True)
            with failure_log.open("a") as handle:
                handle.write(json.dumps(result) + "\n")
        print(json.dumps(result), flush=True)
        if i + 1 < polls:
            time.sleep(interval)


def initialize_db(path):
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(
        """CREATE TABLE IF NOT EXISTS batches(batch_id INTEGER PRIMARY KEY, rows INTEGER);
    CREATE TABLE IF NOT EXISTS revisions(closure_key TEXT, revision TEXT, source_epoch REAL, payload TEXT, PRIMARY KEY(closure_key,revision));
    CREATE TABLE IF NOT EXISTS latest(closure_key TEXT PRIMARY KEY, source_epoch REAL, fetched_epoch REAL, payload TEXT);
    CREATE TABLE IF NOT EXISTS snapshot_members(fetched_epoch REAL,closure_key TEXT,PRIMARY KEY(fetched_epoch,closure_key));
    CREATE TABLE IF NOT EXISTS snapshot_polls(fetched_epoch REAL PRIMARY KEY, records INTEGER);"""
    )
    return db


def consume_batch(rows, batch_id, path):
    db = initialize_db(path)
    if db.execute(
        "SELECT 1 FROM batches WHERE batch_id=?", (int(batch_id),)
    ).fetchone():
        db.close()
        return
    with db:
        for r in rows:
            p = json.dumps(r, allow_nan=False)
            source = r["source_epoch"] or 0
            db.execute(
                "INSERT OR IGNORE INTO revisions VALUES (?,?,?,?)",
                (r["closure_key"], r["revision"], source, p),
            )
            db.execute(
                """INSERT INTO latest VALUES (?,?,?,?) ON CONFLICT(closure_key) DO UPDATE SET source_epoch=excluded.source_epoch,fetched_epoch=excluded.fetched_epoch,payload=excluded.payload
              WHERE excluded.source_epoch>latest.source_epoch OR (excluded.source_epoch=latest.source_epoch AND excluded.fetched_epoch>=latest.fetched_epoch)""",
                (r["closure_key"], source, r["fetched_epoch"], p),
            )
            db.execute(
                "INSERT OR IGNORE INTO snapshot_members VALUES (?,?)",
                (r["fetched_epoch"], r["closure_key"]),
            )
        for epoch, count in Counter(r["fetched_epoch"] for r in rows).items():
            db.execute(
                "INSERT OR IGNORE INTO snapshot_polls VALUES (?,?)", (epoch, count)
            )
        db.execute("INSERT INTO batches VALUES (?,?)", (int(batch_id), len(rows)))
    db.close()


def current_snapshot(path):
    db = initialize_db(path)
    latest_poll = db.execute(
        "SELECT max(fetched_epoch) FROM snapshot_polls"
    ).fetchone()[0]
    if latest_poll is None:
        records = db.execute(
            "SELECT payload FROM latest WHERE fetched_epoch=(SELECT max(fetched_epoch) FROM latest) ORDER BY closure_key"
        ).fetchall()
    else:
        records = db.execute(
            """SELECT l.payload FROM latest l JOIN snapshot_members s USING(closure_key)
          WHERE s.fetched_epoch=? ORDER BY l.closure_key""",
            (latest_poll,),
        ).fetchall()
    result = [json.loads(r[0]) for r in records]
    for item in result:
        item["seen_in_snapshot_epoch"] = latest_poll or item["fetched_epoch"]
    db.close()
    return result


def stream(root, available_now=True):
    from pyspark.sql import SparkSession, functions as F

    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    (root / "inbox").mkdir(exist_ok=True)
    spark = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("CaltransLiveClosures")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    schema = "closure_key STRING,revision STRING,source_epoch DOUBLE,fetched_epoch DOUBLE,source_age_sec DOUBLE,fresh BOOLEAN,freeway INT,direction STRING,begin_name STRING,end_name STRING,begin_postmile DOUBLE,end_postmile DOUBLE,postmile_prefix STRING,latitude DOUBLE,longitude DOUBLE,coordinates_valid BOOLEAN,start_epoch DOUBLE,end_epoch DOUBLE,status STRING,facility STRING,work STRING,lanes_closed STRING,district DOUBLE"

    def sink(frame, batch_id):
        rows = [r.asDict() for r in frame.collect()]
        consume_batch(rows, batch_id, root / "live.sqlite")
        items = current_snapshot(root / "live.sqlite")
        temp = root / ".latest.json.tmp"
        temp.write_text(json.dumps(items, indent=2))
        temp.replace(root / "latest.json")

    reader = (
        spark.readStream.schema(schema)
        .option("maxFilesPerTrigger", 1)
        .json(str(root / "inbox"))
    )
    writer = (
        reader.filter(F.col("district") == 12)
        .writeStream.foreachBatch(sink)
        .option("checkpointLocation", str(root / "checkpoint"))
    )
    query = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime="15 seconds")
    ).start()
    try:
        query.awaitTermination()
    finally:
        spark.stop()
