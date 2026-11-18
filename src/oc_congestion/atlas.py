"""Idempotent Atlas loads and an independent MQL recurrence calculation.
Credentials come from the environment. Exceptions never print the URI.
"""
import json
import os
from pathlib import Path
import pandas as pd

RECURRENCE_PIPELINE=[
    {'$match':{'eligible':True}},
    {'$group':{'_id':'$station_version_id','eligible_days':{'$sum':1},'congested_days':{'$sum':{'$cond':[{'$gt':['$episodes',0]},1,0]}},'sum_minutes':{'$sum':'$episode_minutes'}}},
    {'$set':{'recurrence':{'$divide':['$congested_days','$eligible_days']},'mean_episode_min':{'$divide':['$sum_minutes','$eligible_days']}}},
    {'$sort':{'recurrence':-1,'mean_episode_min':-1,'_id':1}}
]

def documents(frame,keys):
    d=frame.copy()
    for c in d.columns:
        if pd.api.types.is_datetime64_any_dtype(d[c]):d[c]=d[c].dt.strftime('%Y-%m-%dT%H:%M:%S')
    result=json.loads(d.to_json(orient='records',date_format='iso'))
    for r in result:r['_id']=':'.join(str(r[k]) for k in keys)
    return result

def export(output):
    root=Path(output);dest=root/'atlas_export';dest.mkdir(exist_ok=True)
    specs={'station_days':('station_day.parquet',['station_version_id','date','rule_id']),'section_summaries':('rankings.parquet',['station_version_id','analysis_start','analysis_end','rule_id'])}
    for collection,(file,keys) in specs.items():
        rows=documents(pd.read_parquet(root/file),keys)
        (dest/f'{collection}.json').write_text(json.dumps(rows,allow_nan=False))
    config=json.loads((root/'config.json').read_text())
    pipeline=[{'$match':{'rule_id':config['rule_id'],'analysis_start':config['start'],'analysis_end':config['end']}},*RECURRENCE_PIPELINE]
    (dest/'recurrence_pipeline.json').write_text(json.dumps(pipeline,indent=2))
    return dest

def load(output):
    from pymongo import MongoClient,ReplaceOne
    uri=os.getenv('MONGODB_URI')
    if not uri:raise ValueError('Set MONGODB_URI in your local environment, never in code')
    root=Path(output);dest=export(root)
    try:
        with MongoClient(uri,serverSelectionTimeoutMS=10000) as client:
            db=client[os.getenv('MONGODB_DATABASE','oc_congestion')]
            for collection in ['station_days','section_summaries']:
                rows=json.loads((dest/f'{collection}.json').read_text())
                for offset in range(0,len(rows),500):
                    db[collection].bulk_write([ReplaceOne({'_id':r['_id']},r,upsert=True) for r in rows[offset:offset+500]],ordered=False)
            db.station_days.create_index([('eligible',1),('station_version_id',1)])
            db.section_summaries.create_index([('recurrence',-1),('mean_episode_min',-1)])
            db.section_summaries.create_index([('Fwy',1),('Dir',1)])
            db.section_summaries.create_index([('Name','text')])
            mql=list(db.station_days.aggregate(json.loads((dest/'recurrence_pipeline.json').read_text())))
    except Exception as ex:
        raise RuntimeError('Atlas operation failed. Check local credentials, access and TLS settings. No connection information has been logged.') from None
    got=pd.DataFrame(mql).rename(columns={'_id':'station_version_id'})
    expected=pd.read_parquet(root/'rankings.parquet')
    checked=expected.merge(got,on='station_version_id',suffixes=('_spark','_mql'),validate='one_to_one')
    if len(checked)!=len(expected):raise AssertionError('Missing section in MQL results')
    for field in ['eligible_days','congested_days','recurrence','mean_episode_min']:
        if not (checked[field+'_spark']-checked[field+'_mql']).abs().le(1e-8).all():raise AssertionError(f'MQL mismatch: {field}')
    result={'sections_checked':len(checked),'fields':['eligible_days','congested_days','recurrence','mean_episode_min'],'mismatches':0,'store':'MongoDB Atlas'}
    (root/'atlas_verification.json').write_text(json.dumps(result,indent=2));return result
