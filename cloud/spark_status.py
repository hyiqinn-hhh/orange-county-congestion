"""Capture Spark executor evidence through the YARN-advertised driver UI."""
import json
from urllib.request import urlopen

apps=json.load(urlopen('http://localhost:8088/ws/v1/cluster/apps?states=RUNNING',timeout=10)).get('apps') or {}
applications=apps.get('app',[])
if not applications:raise SystemExit('No running YARN application')
application=next((a for a in applications if a.get('name')=='OrangeCountyCongestion'),applications[0])
ui=application['trackingUrl'].rstrip('/')
if not ui.startswith('http'):ui='http://'+ui
base=ui+'/api/v1/applications'
a=json.load(urlopen(base,timeout=10))[0]['id']
stages=json.load(urlopen(base+'/'+a+'/stages',timeout=10))
executors=json.load(urlopen(base+'/'+a+'/executors',timeout=10))
print(json.dumps({'application_id':a,'active_stages':[{k:s.get(k) for k in ['stageId','name','status','numTasks','numCompleteTasks','inputBytes']} for s in stages if s['status']=='ACTIVE'],'completed_stages':sum(s['status']=='COMPLETE' for s in stages),'executors':[{k:e.get(k) for k in ['id','hostPort','isActive','activeTasks','completedTasks','totalInputBytes']} for e in executors]},indent=2))
