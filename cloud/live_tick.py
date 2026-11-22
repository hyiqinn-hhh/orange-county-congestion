"""One scheduled collection/processing cycle on the persistent cloud VM."""
import json
import os
from pathlib import Path
import subprocess
import time
from google.cloud import storage
from oc_congestion.live import fetch_once, stream
from oc_congestion.bronze import ingest_file
from oc_congestion.pems_stream import stream as pems_stream

root=Path(os.getenv("PEMS_STATE","/var/lib/pems"));root.mkdir(parents=True,exist_ok=True)
bucket=storage.Client().bucket(os.environ["PEMS_BUCKET"])

def upload(path,key):
    bucket.blob(key).upload_from_filename(str(path))

status={"started_epoch":time.time(),"closure_success":False,"pems_success":False}
try:
    fetch_once(root/"closures")
    stream(root/"closures",available_now=True)
    upload(root/"closures/latest.json","live/closures/latest.json")
    upload(root/"closures/latest_fetch.json","live/closures/latest_fetch.json")
    status["closure_success"]=True
except Exception as ex:
    status["closure_error"]=type(ex).__name__
try:
    incoming=root/"pems/raw";incoming.mkdir(parents=True,exist_ok=True)
    files=list(bucket.list_blobs(prefix="bronze/incoming/raw/"))
    generation_path=root/"pems/source_generations.json"
    generations=json.loads(generation_path.read_text()) if generation_path.exists() else {}
    for blob in files:
        name=Path(blob.name).name
        if not name.startswith("d12_text_station_5min_") or not name.endswith(".txt.gz"):continue
        if name in generations and generations[name]!=str(blob.generation):
            raise ValueError("A landed source was revised; preserve both versions for review")
        local=incoming/name
        if not local.exists():
            draft=local.with_suffix(".download");blob.download_to_filename(str(draft));draft.replace(local)
        audit=ingest_file(local,root/"pems/bronze")
        generations[name]=str(blob.generation)
        generation_path.write_text(json.dumps(generations))
        upload(root/"pems/bronze/audit"/(audit["date"]+".json"),"bronze/incoming/audit/"+audit["date"]+".json")
    if files:
        pems_stream(root/"pems",root/"metadata")
        for directory in ["bronze/traffic","silver","gold"]:
            for p in (root/"pems"/directory).rglob("*"):
                if p.is_file() and not p.name.startswith("."):
                    prefix={"bronze/traffic":"bronze/incoming/traffic","silver":"silver/incoming","gold":"gold/incoming"}[directory]
                    upload(p,prefix+"/"+str(p.relative_to(root/"pems"/directory)))
        if (root/"pems/latest.json").exists():upload(root/"pems/latest.json","live/pems/latest.json")
    status["pems_success"]=True
    status["pems_source_files"]=sum(b.name.endswith(".txt.gz") for b in files)
    status["pems_acquisition"]="Operator-authorized arrivals; no automated Clearinghouse download"
except Exception as ex:
    status["pems_error"]=type(ex).__name__
status["finished_epoch"]=time.time()
p=root/"status.json";p.write_text(json.dumps(status,indent=2));upload(p,"live/status.json")
print(json.dumps(status),flush=True)
if not status["closure_success"] or not status["pems_success"]:raise SystemExit(1)
