"""Download only verified bounded gold tables and current operational context."""
import json
from pathlib import Path
from google.cloud import storage


def sync(bucket_name, root, live):
    root=Path(root);live=Path(live)
    root.mkdir(parents=True,exist_ok=True);live.mkdir(parents=True,exist_ok=True)
    bucket=storage.Client().bucket(bucket_name)
    pointer=json.loads(bucket.blob("gold/current.json").download_as_text())
    if not pointer.get("verified"):raise ValueError("Gold pointer is not verified")
    marker=root/"cloud_run.json"
    if not marker.exists() or json.loads(marker.read_text()).get("run")!=pointer["run"]:
        for blob in bucket.list_blobs(prefix=pointer["gold_prefix"]+"/"):
            rel=blob.name[len(pointer["gold_prefix"])+1:]
            if not rel or rel.endswith("/") or rel.startswith("atlas_export/") or rel.startswith("queries/"):continue
            if Path(rel).name in {"station_day.csv","episodes.csv"}:continue
            if Path(rel).suffix not in {".json",".csv",".parquet",".png"}:continue
            target=root/rel;target.parent.mkdir(parents=True,exist_ok=True)
            draft=target.with_suffix(target.suffix+".tmp");blob.download_to_filename(str(draft));draft.replace(target)
        marker.write_text(json.dumps(pointer))
    for remote,local in [("live/closures/latest.json","latest.json"),("live/status.json","status.json"),("live/pems/latest.json","pems_latest.json")]:
        blob=bucket.blob(remote)
        if blob.exists():
            target=live/local;draft=target.with_suffix(".tmp")
            blob.download_to_filename(str(draft));draft.replace(target)
    return pointer["run"]
