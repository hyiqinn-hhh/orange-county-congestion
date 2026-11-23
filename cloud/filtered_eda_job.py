"""Profile full filtered silver history and publish bounded EDA tables."""
import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import hashlib

p=argparse.ArgumentParser()
p.add_argument('--silver',required=True)
p.add_argument('--output-uri',required=True)
p.add_argument('--module-uri',required=True)
a=p.parse_args()
stage=Path(tempfile.mkdtemp(prefix='filtered-eda-'))
module_path=stage/'filtered_profile.py'
subprocess.run(['gcloud','storage','cp',a.module_uri,str(module_path)],check=True)
spec=importlib.util.spec_from_file_location('filtered_profile',module_path)
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
out=stage/'profiles'
report=module.profile_filtered(a.silver,out)
report['profiler_sha256']=hashlib.sha256(module_path.read_bytes()).hexdigest()
(out/'profile_report.json').write_text(json.dumps(report,indent=2,default=str)+'\n')
subprocess.run(['gcloud','storage','rsync','--recursive',str(out),a.output_uri],check=True)
print('PUBLISHED_FILTERED_EDA '+a.output_uri,flush=True)
