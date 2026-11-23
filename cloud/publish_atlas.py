"""Publish checked server-returned Atlas results for a verified cloud gold run."""
import argparse
import base64
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile


def read_secret(resource):
    import google.auth
    from google.auth.transport.requests import AuthorizedSession
    credentials,_=google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
    response=AuthorizedSession(credentials).get('https://secretmanager.googleapis.com/v1/'+resource+':access',timeout=30)
    if response.status_code!=200:
        raise RuntimeError('The runtime cannot access the Atlas connection secret')
    return base64.b64decode(response.json()['payload']['data']).decode().strip()


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--bucket',required=True)
    p.add_argument('--run',required=True)
    p.add_argument('--bundle',required=True)
    p.add_argument('--atlas-secret',required=True)
    a=p.parse_args()
    stage=Path(tempfile.mkdtemp(prefix='pems-atlas-'))
    def copy(source,dest):subprocess.run(['gcloud','storage','cp',source,str(dest)],check=True)
    copy(a.bundle,stage/'project.zip')
    with zipfile.ZipFile(stage/'project.zip') as z:z.extractall(stage/'project')
    sys.path.insert(0,str(stage/'project/src'))
    out=stage/'gold';out.mkdir()
    prefix=f'gs://{a.bucket}/gold/{a.run}'
    for name in ['cloud_verification.json','config.json','manifest.json','rankings.parquet','station_day.parquet','station_versions.csv']:
        copy(prefix+'/'+name,out/name)
    if not json.loads((out/'cloud_verification.json').read_text()).get('passed'):
        raise ValueError('Only a verified cloud run can be published')
    from oc_congestion.atlas import load
    os.environ['MONGODB_URI']=read_secret(a.atlas_secret)
    try:result=load(out)
    finally:os.environ.pop('MONGODB_URI',None)
    for name in ['atlas_query_snapshot.json','atlas_verification.json']:
        copy(str(out/name),prefix+'/'+name)
    snapshot=json.loads((out/'atlas_query_snapshot.json').read_text())
    publication={'run':a.run,'gold_prefix':f'gold/{a.run}','verified':True,
                 'atlas_live_verified':True,'published_utc':datetime.now(timezone.utc).isoformat(),
                 'atlas_queried_at_utc':snapshot['queried_at_utc']}
    pointer=stage/'current.json';pointer.write_text(json.dumps(publication))
    copy(str(pointer),f'gs://{a.bucket}/gold/current.json')
    print(json.dumps(result),flush=True)

if __name__=='__main__':main()
