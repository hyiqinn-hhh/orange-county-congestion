# PeMS exploratory analysis

Open **[PeMS_Filtered_EDA.ipynb](PeMS_Filtered_EDA.ipynb)** for the executed analysis, embedded figures, result tables and conclusions.

The primary population is 179,494,835 quality-screened five-minute observations. The complete interval profiles were computed on two Spark worker computers. The default notebook replay reads bounded aggregate tables from `examples/final/filtered_eda`; it does not require access to the private raw archive. Every chart is regenerated from those checked tables. Derived episode and section distributions use their separately labeled populations.

```bash
pip install -r notebooks/requirements.txt
jupyter nbconvert --execute --to notebook --inplace notebooks/PeMS_Filtered_EDA.ipynb
```

The final notebook cell contains the distributed profiling implementation from `src/oc_congestion/filtered_profile.py`. Full source scans use `cloud/create_eda_cluster.sh`, `cloud/submit_filtered_eda.sh` and the private silver archive documented in the notebook. Its provenance records the source hash, Spark application, worker hosts and exact population checks. Quantiles are explicitly approximate; histogram and grouped counts are exact.
