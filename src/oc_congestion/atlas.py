"""Idempotent Atlas loads and an independent MQL recurrence calculation.
Credentials come from the environment. Exceptions never print the URI.
"""

import json
import hashlib
import os
from pathlib import Path
import pandas as pd
from .domain import Rules, calendar_days, transition_day


def recurrence_pipeline(config, identity="station_version_id"):
    rules = Rules(
        **{k: v for k, v in config.items() if k in Rules.__dataclass_fields__}
    )
    expected = sum(not transition_day(d) for d in calendar_days(rules))
    return [
        {
            "$match": {
                "rule_id": config["rule_id"],
                "analysis_start": config["start"],
                "analysis_end": config["end"],
            }
        },
        {
            "$group": {
                "_id": "$" + identity,
                "expected_days": {
                    "$sum": {"$cond": [{"$ifNull": ["$dst_excluded", False]}, 0, 1]}
                },
                "eligible_days": {"$sum": {"$cond": ["$eligible", 1, 0]}},
                "congested_days": {
                    "$sum": {
                        "$cond": [
                            {"$and": ["$eligible", {"$gt": ["$episodes", 0]}]},
                            1,
                            0,
                        ]
                    }
                },
                "sum_minutes": {
                    "$sum": {"$cond": ["$eligible", "$episode_minutes", 0]}
                },
            }
        },
        {"$set": {"expected_days": expected}},
        {
            "$match": {
                "eligible_days": {"$gt": 0},
                "$expr": {
                    "$gte": [
                        "$eligible_days",
                        {
                            "$ceil": {
                                "$multiply": [
                                    "$expected_days",
                                    config["period_coverage"],
                                ]
                            }
                        },
                    ]
                },
            }
        },
        {
            "$set": {
                "recurrence": {"$divide": ["$congested_days", "$eligible_days"]},
                "mean_episode_min": {"$divide": ["$sum_minutes", "$eligible_days"]},
            }
        },
        {"$sort": {"recurrence": -1, "mean_episode_min": -1, "_id": 1}},
    ]


def documents(frame, keys):
    d = frame.copy()
    for c in d.columns:
        if pd.api.types.is_datetime64_any_dtype(d[c]):
            d[c] = d[c].dt.strftime("%Y-%m-%dT%H:%M:%S")
    result = json.loads(d.to_json(orient="records", date_format="iso"))
    for r in result:
        r["_id"] = ":".join(str(r[k]) for k in keys)
    return result


def export(output):
    root = Path(output)
    dest = root / "atlas_export"
    dest.mkdir(exist_ok=True)
    from .profiles import build, pipeline

    config = json.loads((root / "config.json").read_text())
    sources = (
        json.loads((root / "manifest.json").read_text())
        if (root / "manifest.json").exists()
        else []
    )
    fingerprint = (
        json.dumps(
            sorted((r["file"], r["sha256"]) for r in sources), separators=(",", ":")
        ).encode()
        + (root / "station_versions.csv").read_bytes()
        + config["rule_id"].encode()
    )
    run_id = hashlib.sha256(fingerprint).hexdigest()[:24]
    config["mongo_run_id"] = run_id
    profiles, identity = build(root, run_id)
    (dest / "section_histories.json").write_text(json.dumps(profiles, allow_nan=False))
    rows = documents(
        pd.read_parquet(root / "rankings.parquet"),
        [identity, "analysis_start", "analysis_end", "rule_id"],
    )
    for row in rows:
        row["section_key"] = row[identity]
        row["run_id"] = run_id
        row["_id"] += ":" + run_id
    (dest / "section_summaries.json").write_text(json.dumps(rows, allow_nan=False))
    (dest / "recurrence_pipeline.json").write_text(
        json.dumps(pipeline(config), indent=2)
    )
    (dest / "run.json").write_text(
        json.dumps(
            {
                "run_id": run_id,
                "section_identity": identity,
                "source_collection": "section_histories",
                "profile_documents": len(profiles),
                "summary_documents": len(rows),
            },
            indent=2,
        )
    )
    return dest


def load(output):
    from pymongo import MongoClient, ReplaceOne

    uri = os.getenv("MONGODB_URI")
    if not uri:
        raise ValueError("Set MONGODB_URI in your local environment, never in code")
    root = Path(output)
    dest = export(root)
    try:
        with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
            db = client[os.getenv("MONGODB_DATABASE", "oc_congestion")]
            for collection in ["section_histories", "section_summaries"]:
                rows = json.loads((dest / f"{collection}.json").read_text())
                for offset in range(0, len(rows), 500):
                    db[collection].bulk_write(
                        [
                            ReplaceOne({"_id": r["_id"]}, r, upsert=True)
                            for r in rows[offset : offset + 500]
                        ],
                        ordered=False,
                    )
            for collection in ["section_histories", "section_summaries"]:
                db[collection].create_index(
                    [("run_id", 1), ("section_key", 1)], name="run_section"
                )
            db.section_summaries.create_index(
                [("recurrence", -1), ("mean_episode_min", -1)]
            )
            db.section_summaries.create_index([("Fwy", 1), ("Dir", 1)])
            db.section_summaries.create_index([("Name", "text")])
            from pymongo.operations import SearchIndexModel

            if "section_names" not in {
                i["name"] for i in db.section_summaries.list_search_indexes()
            }:
                db.section_summaries.create_search_index(
                    SearchIndexModel(
                        definition={"mappings": {"dynamic": True}}, name="section_names"
                    )
                )
            mql = list(
                db.section_histories.aggregate(
                    json.loads((dest / "recurrence_pipeline.json").read_text())
                )
            )
    except Exception as ex:
        raise RuntimeError(
            "Atlas operation failed. Check local credentials, access and TLS settings. No connection information has been logged."
        ) from None
    expected = pd.read_parquet(root / "rankings.parquet")
    identity = "section_id" if "section_id" in expected else "station_version_id"
    got = pd.DataFrame(mql).rename(columns={"_id": identity})
    checked = expected.merge(
        got, on=identity, suffixes=("_spark", "_mql"), validate="one_to_one"
    )
    if len(checked) != len(expected) or len(got) != len(expected):
        raise AssertionError("MQL and Spark eligibility cohorts differ")
    for field in ["eligible_days", "congested_days", "recurrence", "mean_episode_min"]:
        if (
            not (checked[field + "_spark"] - checked[field + "_mql"])
            .abs()
            .le(1e-8)
            .all()
        ):
            raise AssertionError(f"MQL mismatch: {field}")
    result = {
        "sections_checked": len(checked),
        "fields": ["eligible_days", "congested_days", "recurrence", "mean_episode_min"],
        "mismatches": 0,
        "store": "MongoDB Atlas",
    }
    (root / "atlas_verification.json").write_text(json.dumps(result, indent=2))
    return result


def search(output, query):
    from pymongo import MongoClient

    config = json.loads((Path(output) / "config.json").read_text())
    export_run = Path(output) / "atlas_export/run.json"
    selector = {
        "rule_id": config["rule_id"],
        "analysis_start": config["start"],
        "analysis_end": config["end"],
    }
    if export_run.exists():
        selector["run_id"] = json.loads(export_run.read_text())["run_id"]
    uri = os.getenv("MONGODB_URI")
    if not uri:
        raise ValueError("Set MONGODB_URI in your local environment")
    pipeline = [
        {
            "$search": {
                "index": "section_names",
                "text": {"query": query, "path": "Name"},
            }
        },
        {"$match": selector},
        {"$sort": {"recurrence": -1, "mean_episode_min": -1, "station_id": 1}},
        {
            "$project": {
                "_id": 0,
                "station_id": 1,
                "Name": 1,
                "Fwy": 1,
                "Dir": 1,
                "recurrence": 1,
                "mean_episode_min": 1,
            }
        },
        {"$limit": 50},
    ]
    try:
        with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
            return list(
                client[
                    os.getenv("MONGODB_DATABASE", "oc_congestion")
                ].section_summaries.aggregate(pipeline)
            )
    except Exception:
        raise RuntimeError(
            "Atlas Search unavailable. Confirm credentials and wait for the index to finish building."
        ) from None
