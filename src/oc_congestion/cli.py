import argparse
import json


def main():
    p = argparse.ArgumentParser(
        description="Orange County congestion research pipeline"
    )
    sub = p.add_subparsers(dest="command", required=True)
    b = sub.add_parser("batch")
    source = b.add_mutually_exclusive_group(required=True)
    source.add_argument("--raw-dir")
    source.add_argument("--bronze-dir")
    b.add_argument("--metadata-dir", required=True)
    b.add_argument("--bronze-data-uri")
    b.add_argument("--traffic-output")
    b.add_argument("--output", required=True)
    b.add_argument("--config", default="configs/pilot.json")
    for name in [
        "verify",
        "model",
        "check-model",
        "eda",
        "sensitivity",
        "atlas-export",
        "atlas-load",
    ]:
        c = sub.add_parser(name)
        c.add_argument("--output", required=True)
    c = sub.add_parser("queries")
    c.add_argument("--output", required=True)
    c.add_argument("--destination")
    c = sub.add_parser("collect")
    c.add_argument("--root", default="artifacts/live")
    c.add_argument("--polls", type=int, default=1)
    c.add_argument("--interval", type=int, default=300)
    c = sub.add_parser("stream")
    c.add_argument("--root", default="artifacts/live")
    c.add_argument("--continuous", action="store_true")
    c = sub.add_parser("atlas-search")
    c.add_argument("--output", required=True)
    c.add_argument("--query", required=True)
    c = sub.add_parser("land")
    c.add_argument("--raw-dir", required=True)
    c.add_argument("--output", required=True)
    c.add_argument("--watch-seconds", type=int, default=0)
    a = p.parse_args()
    if a.command == "land":
        from pathlib import Path
        from .bronze import ingest_file, watch

        if a.watch_seconds:
            watch(a.raw_dir, a.output, a.watch_seconds)
            return
        reports = [
            ingest_file(p, a.output)
            for p in sorted(Path(a.raw_dir).glob("d12_text_station_5min_*.txt.gz"))
        ]
        result = {
            "files": len(reports),
            "source_rows": sum(r["source_rows"] for r in reports),
            "mainline_rows": sum(r["mainline_rows"] for r in reports),
            "quarantined_rows": sum(
                r.get("quarantined_out_of_date_rows", 0) for r in reports
            ),
        }
    elif a.command == "batch":
        from .batch import run

        result = run(
            a.raw_dir, a.metadata_dir, a.output, json.load(open(a.config)), a.bronze_dir,
            a.bronze_data_uri, a.traffic_output
        )
    elif a.command == "verify":
        from .verify import run

        result = run(a.output)
    elif a.command == "model":
        from .model import run

        result = run(a.output)
    elif a.command == "check-model":
        from .check_model import run

        result = run(a.output)
    elif a.command == "eda":
        from .eda import run

        result = run(a.output)
    elif a.command == "sensitivity":
        from .sensitivity import run

        result = run(a.output)
    elif a.command in ["atlas-export", "atlas-load"]:
        from .atlas import export, load

        result = (
            str(export(a.output)) if a.command == "atlas-export" else load(a.output)
        )
    elif a.command == "atlas-search":
        from .atlas import search

        result = search(a.output, a.query)
    elif a.command == "queries":
        from .queries import run
        result = run(a.output, a.destination)
    elif a.command == "collect":
        from .live import collect

        collect(a.root, a.polls, a.interval)
        return
    elif a.command == "stream":
        from .live import stream

        stream(a.root, not a.continuous)
        return
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
