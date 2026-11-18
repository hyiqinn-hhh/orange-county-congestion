"""Research dashboard. Run: streamlit run app.py"""
import json
import os
import time
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title='Orange County congestion',layout='wide')
root=Path(os.getenv('OC_RESULTS','artifacts/pilot'));live=Path(os.getenv('OC_LIVE','artifacts/live'))
st.title('Recurring freeway congestion in Orange County')
st.write('A screening tool for transportation planners and operations staff. Rankings identify monitored sections to investigate. They do not establish congestion causes or justify road expansion.')

@st.cache_data(ttl=30)
def read_tables(directory):
    p=Path(directory)
    if (p/'rankings.parquet').exists():return pd.read_parquet(p/'rankings.parquet'),pd.read_parquet(p/'station_day.parquet')
    # Small committed results let the interface open before restricted raw data is downloaded.
    sample=Path('examples/pilot')
    return pd.read_csv(sample/'rankings.csv'),None

rank,daily=read_tables(str(root))
if st.sidebar.button('Refresh results'):
    st.cache_data.clear();st.rerun()
start=rank.analysis_start.iloc[0];end=rank.analysis_end.iloc[0]
st.caption(f'Historical analysis: {start} to {end}. Local analytical results. Live closure context is a separate, current source.')
route=st.sidebar.selectbox('Freeway',['All']+sorted(rank.Fwy.unique().astype(int).tolist()))
direction=st.sidebar.selectbox('Direction',['All','N','S','E','W'])
q=st.sidebar.text_input('Station name or ID')
selected=rank.copy()
if route!='All':selected=selected[selected.Fwy.eq(route)]
if direction!='All':selected=selected[selected.Dir.eq(direction)]
if q:selected=selected[selected.Name.str.contains(q,case=False,regex=False)|selected.station_id.astype(str).str.contains(q,regex=False)]
a,b,c=st.columns(3);a.metric('Eligible monitored sections',len(selected));b.metric('Episodes on every eligible day',int(selected.congested_days.eq(selected.eligible_days).sum()));c.metric('Historical window',f'{start} – {end}')
tabs=st.tabs(['Rankings','Section detail','Data quality','Live closure context','Model review'])
with tabs[0]:
    st.subheader('Sections to investigate first')
    st.caption('Ordered by recurrence, then mean daily minutes in episodes. Coverage rules apply before ranking.')
    show=['station_id','Name','Fwy','Dir','congested_days','eligible_days','recurrence','mean_episode_min','mean_coverage']
    st.dataframe(selected[show],hide_index=True,use_container_width=True)
    st.download_button('Download filtered rankings',selected.to_csv(index=False),'rankings.csv','text/csv')
    points=selected[['Latitude','Longitude']].rename(columns={'Latitude':'latitude','Longitude':'longitude'}).dropna()
    if len(points):st.map(points)
with tabs[1]:
    if selected.empty:st.info('No sections match these filters.')
    else:
        sid=st.selectbox('Section',selected.station_version_id.tolist(),format_func=lambda x:f"{x}: {selected[selected.station_version_id.eq(x)].Name.iloc[0]}")
        row=selected[selected.station_version_id.eq(sid)].iloc[0]
        st.write(f"{int(row.Fwy)} {row.Dir}, {row.Name}: {int(row.congested_days)} of {int(row.eligible_days)} eligible days with a qualifying episode.")
        if daily is not None:
            d=daily[daily.station_version_id.eq(sid)].copy();d['date']=pd.to_datetime(d.date)
            st.bar_chart(d.set_index('date')[['episode_minutes']]);st.dataframe(d[['date','coverage','eligible','episodes','episode_minutes','congested_flow']],hide_index=True)
        else:st.info('Run the batch pipeline for daily detail. The committed example contains summary results only.')
with tabs[2]:
    st.write('An interval is usable when observed lane points are at least 80%, speed is between 0 and 100 mph, and flow is nonnegative. An eligible day needs at least 90% usable intervals. Missing or unusable intervals break episodes.')
    for name in ['eda_report.json','verification.json','run.json','atlas_verification.json']:
        p=root/name
        if p.exists():
            with st.expander(name):st.json(json.loads(p.read_text()))
    st.warning('Excluded stations are not necessarily uncongested. These observations cannot answer the question reliably for those sections.')
with tabs[3]:
    st.write('Current Caltrans lane-closure reports. A matching freeway/direction gives corridor context only. These current closures cannot explain the historical pilot.')
    p=live/'latest.json'
    if p.exists():
        closures=pd.DataFrame(json.loads(p.read_text()))
        age=time.time()-closures.fetched_epoch.max()
        st.caption(f'Snapshot collected {age/60:.0f} minutes ago. Refresh results after the collector processes a new snapshot.')
        if age>900:st.warning('The saved closure snapshot is over 15 minutes old.')
        closures['record_age_min']=(time.time()-closures.source_epoch)/60
        if route!='All':closures=closures[closures.freeway.eq(route)]
        if direction!='All':closures=closures[closures.direction.eq(direction)]
        st.dataframe(closures[['freeway','direction','begin_name','end_name','status','work','record_age_min']],hide_index=True,use_container_width=True)
        st.caption('scheduled_window means the planned time window is open; it does not confirm that crews started work. Source timestamps are record modification times. Collection time and source time remain separate.')
    else:st.info('Start the collector and Structured Streaming consumer to show current context. No synthetic live records are displayed.')
with tabs[4]:
    p=root/'model_scores.csv'
    st.write('Isolation Forest scores unusual station-days using an earlier historical baseline. It flags cases for review; it does not classify causes or provide a calibrated risk probability.')
    if p.exists():
        scores=pd.read_csv(p);st.dataframe(scores[['station_id','date','episode_minutes','episode_minutes_median','anomaly_score','review_flag']],hide_index=True)
        st.json(json.loads((root/'model_report.json').read_text()))
    else:st.info('Run the model step to produce held-out scores.')
