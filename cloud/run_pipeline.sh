#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?}" "${PEMS_BUCKET:?}" "${PEMS_RUN:?}" "${PEMS_BUNDLE:?}" "${ATLAS_SECRET:?}"
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-pems-history}
GCP_ACCOUNT=${GCP_ACCOUNT:-$(gcloud config get-value account)}
export REGION CLUSTER GCP_ACCOUNT GCP_PROJECT PEMS_BUCKET PEMS_RUN PEMS_BUNDLE
ROOT=$(cd "$(dirname "$0")/.." && pwd)
bash "$ROOT/cloud/submit_history.sh"
gcloud dataproc jobs submit pyspark "gs://$PEMS_BUCKET/code/publish_atlas.py" \
 --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --region="$REGION" --cluster="$CLUSTER" \
 -- --bucket "$PEMS_BUCKET" --run "$PEMS_RUN" --bundle "$PEMS_BUNDLE" --atlas-secret "$ATLAS_SECRET"
gcloud dataproc clusters stop "$CLUSTER" --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --region="$REGION" --quiet
gcloud compute instances start pems-live --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --zone="${LIVE_ZONE:-us-central1-a}" --quiet
gcloud run services update pems-dashboard --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --region="$REGION" --scaling=auto --quiet
