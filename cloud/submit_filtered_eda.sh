#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?}" "${PEMS_BUCKET:?}"
GCP_ACCOUNT=${GCP_ACCOUNT:-$(gcloud config get-value account)}
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-pems-eda}
SILVER_RUN=${SILVER_RUN:-history-2022-2025-20261123}
EDA_RUN=${EDA_RUN:-filtered-20261123}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
MODULE_SHA=$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$ROOT/src/oc_congestion/filtered_profile.py")
PREFIX="gs://$PEMS_BUCKET/code/eda/$MODULE_SHA"
gcloud storage cp "$ROOT/src/oc_congestion/filtered_profile.py" "$ROOT/cloud/filtered_eda_job.py" "$PREFIX/" --project="$GCP_PROJECT" --account="$GCP_ACCOUNT"
gcloud dataproc jobs submit pyspark "$PREFIX/filtered_eda_job.py" \
  --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --region="$REGION" --cluster="$CLUSTER" \
  --properties=spark.submit.deployMode=client \
  -- --silver "gs://$PEMS_BUCKET/silver/$SILVER_RUN/traffic_5min" \
  --output-uri "gs://$PEMS_BUCKET/eda/$EDA_RUN" --module-uri "$PREFIX/filtered_profile.py"
