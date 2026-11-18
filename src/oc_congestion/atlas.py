"""Idempotent Atlas loads and an independent MQL recurrence calculation.
Credentials come from the environment. Exceptions never print the URI.
"""
import json
import os
from pathlib import Path
import pandas as pd

def recurrence_pipeline(config):
    return [
      {'$match':{'rule_id':config['rule_id'],'analysis_start':config['start'],'analysis_end':config['end']}},
      {'$group':{'_id':'$station_version_id',
        'expected_days':{'$sum':{'$cond':[{'$ifNull':['$dst_excluded',False]},0,1]}},
        'eligible_days':{'$sum':{'$cond':['$eligible',1,0]}},
        'congested_days':{'$sum':{'$cond':[{'$and':['$eligible',{'$gt':['$episodes',0]}]},1,0]}},
        'sum_minutes':{'$sum':{'$cond':['$eligible','$episode_minutes',0]}}}},
      {'$match':{'eligible_days':{'$gt':0},'$expr':{'$gte':['$eligible_days',{'$ceil':{'$multiply':['$expected_days',config['period_coverage']]}}]}}},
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
    pipeline=recurrence_pipeline(config)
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
            for collection in ['station_days','section_summaries']:
                db[collection].create_index([('rule_id',1),('analysis_start',1),('analysis_end',1),('station_version_id',1)],name='run_station')
            db.section_summaries.create_index([('recurrence',-1),('mean_episode_min',-1)])
            db.section_summaries.create_index([('Fwy',1),('Dir',1)])
            db.section_summaries.create_index([('Name','text')])
            from pymongo.operations import SearchIndexModel
            if 'section_names' not in {i['name'] for i in db.section_summaries.list_search_indexes()}:
                db.section_summaries.create_search_index(SearchIndexModel(definition={'mappings':{'dynamic':True}},name='section_names'))
            mql=list(db.station_days.aggregate(json.loads((dest/'recurrence_pipeline.json').read_text())))
    except Exception as ex:
        raise RuntimeError('Atlas operation failed. Check local credentials, access and TLS settings. No connection information has been logged.') from None
    got=pd.DataFrame(mql).rename(columns={'_id':'station_version_id'})
    expected=pd.read_parquet(root/'rankings.parquet')
    checked=expected.merge(got,on='station_version_id',suffixes=('_spark','_mql'),validate='one_to_one')
    if len(checked)!=len(expected) or len(got)!=len(expected):raise AssertionError('MQL and Spark eligibility cohorts differ')
    for field in ['eligible_days','congested_days','recurrence','mean_episode_min']:
        if not (checked[field+'_spark']-checked[field+'_mql']).abs().le(1e-8).all():raise AssertionError(f'MQL mismatch: {field}')
    result={'sections_checked':len(checked),'fields':['eligible_days','congested_days','recurrence','mean_episode_min'],'mismatches':0,'store':'MongoDB Atlas'}
    (root/'atlas_verification.json').write_text(json.dumps(result,indent=2));return result

def search(output,query):
    from pymongo import MongoClient
    config=json.loads((Path(output)/'config.json').read_text())
    uri=os.getenv('MONGODB_URI')
    if not uri:raise ValueError('Set MONGODB_URI in your local environment')
    pipeline=[{'$search':{'index':'section_names','text':{'query':query,'path':'Name'}}},
      {'$match':{'rule_id':config['rule_id'],'analysis_start':config['start'],'analysis_end':config['end']}},
      {'$sort':{'recurrence':-1,'mean_episode_min':-1,'station_id':1}},
      {'$project':{'_id':0,'station_id':1,'Name':1,'Fwy':1,'Dir':1,'recurrence':1,'mean_episode_min':1}}, {'$limit':50}]
    try:
        with MongoClient(uri,serverSelectionTimeoutMS=10000) as client:
            return list(client[os.getenv('MONGODB_DATABASE','oc_congestion')].section_summaries.aggregate(pipeline))
    except Exception:
        raise RuntimeError('Atlas Search unavailable. Confirm credentials and wait for the index to finish building.') from None
