"""Dataproc driver: full bronze history -> silver -> checked gold."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile


def sync(source, target):
    subprocess.run(["gcloud","storage","rsync","--recursive",source,str(target)],check=True)


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--bucket",required=True)
    p.add_argument("--run",required=True)
    p.add_argument("--bundle",required=True)
    a=p.parse_args()
    base=f"gs://{a.bucket}"
    stage=Path(tempfile.mkdtemp(prefix="pems-history-"))
    subprocess.run(["gcloud","storage","cp",a.bundle,str(stage/"project.zip")],check=True)
    with zipfile.ZipFile(stage/"project.zip") as z:z.extractall(stage/"project")
    project=stage/"project"
    sys.path.insert(0,str(project/"src"))
    from oc_congestion.batch import run
    from oc_congestion.verify import run as verify
    from oc_congestion.eda import run as eda
    from oc_congestion.sensitivity import run as sensitivity
    from oc_congestion.queries import run as queries
    from oc_congestion.atlas import export
    bronze=stage/"bronze";meta=stage/"metadata";out=stage/"gold"
    sync(f"{base}/bronze/pems/audit",bronze/"audit")
    sync(f"{base}/bronze/metadata",meta)
    config=json.loads((project/"configs/cloud_history.json").read_text())
    silver=f"{base}/silver/{a.run}/traffic_5min"
    print("STAGE distributed_transform",flush=True)
    audit=run(None,meta,out,config,bronze,bronze_data_uri=f"{base}/bronze/pems/traffic",traffic_output=silver)
    if len(audit["task_hosts"])<2:raise ValueError("Full-history processing did not demonstrate multiple worker hosts")
    sync(str(out),f"{base}/gold/{a.run}")
    # Independent file-based verification uses a local disk scan on the driver;
    # the full interval transform above remains distributed across YARN workers.
    sync(silver,out/"traffic_5min")
    print("STAGE independent_verification",flush=True)
    verify(out)
    print("STAGE exploratory_analysis",flush=True)
    eda(out)
    print("STAGE sensitivity",flush=True)
    sensitivity(out)
    from oc_congestion.evidence import build as evidence
    evidence(out)
    print("STAGE analytical_queries",flush=True)
    queries(out);export(out)
    from oc_congestion.model import run as model
    from oc_congestion.check_model import run as check_model
    print("STAGE model_validation",flush=True)
    model(out);check_model(out)
    # All rows must agree with the committed full-history baseline.
    import pandas as pd
    reference=pd.read_parquet(project/"examples/final/rankings.parquet")
    actual=pd.read_parquet(out/"rankings.parquet")
    cols=["section_id","eligible_days","congested_days","recurrence","mean_episode_min","congested_flow"]
    pd.testing.assert_frame_equal(reference[cols].sort_values("section_id").reset_index(drop=True),actual[cols].sort_values("section_id").reset_index(drop=True),check_dtype=False,rtol=0,atol=1e-6)
    # Existing actual Atlas query results serve the same verified source cohort.
    # checked_query_rankings compares every field before publishing the snapshot.
    from oc_congestion.atlas import checked_query_rankings
    saved=json.loads((project/"examples/final/atlas_query_snapshot.json").read_text())
    checked_query_rankings(actual,saved["records"])
    atlas_run=json.loads((out/"atlas_export/run.json").read_text())["run_id"]
    if saved["run_id"]!=atlas_run:raise ValueError("Atlas snapshot source-run identity differs")
    (out/"atlas_query_snapshot.json").write_text(json.dumps(saved,indent=2))
    (out/"cloud_verification.json").write_text(json.dumps({"passed":True,"source_run":atlas_run,"baseline_sections":len(reference),"cloud_sections":len(actual),"spark_master":audit["spark_master"],"spark_application_id":audit["spark_application_id"],"executor_status":audit["executor_status"],"task_hosts":audit["task_hosts"],"silver_uri":silver,"gold_uri":f"{base}/gold/{a.run}","verification":"independent numeric-field DuckDB reconstruction; full baseline ranking and actual returned Atlas result comparison"},indent=2))
    # Publish reports and bounded gold files only. Silver has its own durable URI.
    for file in out.iterdir():
        if file.is_file():subprocess.run(["gcloud","storage","cp",str(file),f"{base}/gold/{a.run}/{file.name}"],check=True)
        elif file.name in {"figures","queries","atlas_export"}:sync(str(file),f"{base}/gold/{a.run}/{file.name}")
    pointer=stage/"current.json";pointer.write_text(json.dumps({"run":a.run,"gold_prefix":f"gold/{a.run}","verified":True}))
    subprocess.run(["gcloud","storage","cp",str(pointer),f"{base}/gold/current.json"],check=True)
    print("PUBLISHED_VERIFIED_GOLD",a.run,flush=True)

if __name__=="__main__":main()
