"""Bounded, restartable landing of daily PeMS downloads.

Downloads stay in the authenticated browser. This module performs no retrieval.
It converts one local gzip at a time, retaining the twelve station-level fields
for mainline stations and an audit of every source row and station type.
"""
import hashlib
import json
from pathlib import Path
import re
import time
import duckdb

def ingest_file(source, root):
    source=Path(source);root=Path(root)
    match=re.fullmatch(r'd12_text_station_5min_(20\d{2})_(\d{2})_(\d{2})\.txt\.gz',source.name)
    if not match:raise ValueError('Expected a District 12 station five-minute file')
    day='-'.join(match.groups());dest=root/'traffic'/f'{day}.parquet';audit=root/'audit'/f'{day}.json'
    dest.parent.mkdir(parents=True,exist_ok=True);audit.parent.mkdir(exist_ok=True)
    digest=hashlib.sha256(source.read_bytes()).hexdigest()
    if audit.exists():
        old=json.loads(audit.read_text())
        if old['sha256']!=digest:raise ValueError(f'Source changed for {day}; preserve both versions for review')
        if dest.exists():return old
    con=duckdb.connect();con.execute("SET memory_limit='512MB'");con.execute('SET threads=2')
    columns={f'c{i}':'VARCHAR' for i in range(52)}
    con.execute('CREATE TEMP TABLE raw AS SELECT * FROM read_csv(?,header=false,columns=?,delim=\',\',quote=\'\',null_padding=true,strict_mode=true)',[str(source),columns])
    shape=con.execute('SELECT c5,count(*) FROM raw GROUP BY c5').fetchall()
    # Fail closed rather than silently discarding bad records or wrong files.
    bad=con.execute("SELECT count(*) FROM raw WHERE try_strptime(c0,'%m/%d/%Y %H:%M:%S') IS NULL OR strftime(try_strptime(c0,'%m/%d/%Y %H:%M:%S'),'%Y-%m-%d')<>? OR try_cast(c2 AS INTEGER)<>12",[day]).fetchone()[0]
    if bad:raise ValueError(f'{bad} malformed or wrong-date/district source rows')
    tmp=dest.with_suffix('.parquet.tmp')
    select='SELECT '+','.join(f'c{i}' for i in range(12))+" FROM raw WHERE c5='ML'"
    escaped=str(tmp).replace("'","''")
    con.execute(f"COPY ({select}) TO '{escaped}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    expected=sum(n for kind,n in shape if kind=='ML')
    actual=con.execute('SELECT count(*) FROM read_parquet(?)',[str(tmp)]).fetchone()[0]
    if expected!=actual:raise AssertionError('Landing row count does not match the source')
    tmp.replace(dest)
    report={'date':day,'file':source.name,'bytes':source.stat().st_size,'sha256':digest,'source_rows':sum(n for _,n in shape),'mainline_rows':actual,'rows_by_station_type':dict(shape),'parquet_bytes':dest.stat().st_size,'verified_rows':True,'source':'Caltrans PeMS Data Clearinghouse; authenticated serial browser download'}
    draft=audit.with_suffix('.json.tmp');draft.write_text(json.dumps(report,indent=2));draft.replace(audit);con.close()
    return report

def watch(downloads,root,seconds=3600):
    """Observe completed files only. Never delete or modify browser downloads."""
    until=time.monotonic()+seconds;seen=set()
    while time.monotonic()<until:
        for source in sorted(Path(downloads).glob('d12_text_station_5min_202[2-5]_??_??.txt.gz')):
            if source.name in seen or source.with_suffix(source.suffix+'.crdownload').exists():continue
            try:
                report=ingest_file(source,root);seen.add(source.name)
                print(json.dumps({'landed':report['date'],'rows':report['mainline_rows'],'bytes':report['parquet_bytes']}),flush=True)
            except Exception as ex:
                print(json.dumps({'file':source.name,'error':str(ex)}),flush=True)
        time.sleep(10)
