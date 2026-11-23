#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?}" "${PEMS_BUCKET:?}" "${PEMS_RUN:?}" "${PEMS_BUNDLE:?}"
gcloud dataproc jobs submit pyspark "gs://$PEMS_BUCKET/code/history_job.py" \
 --project="$GCP_PROJECT" --account="${GCP_ACCOUNT:-$(gcloud config get-value account)}" \
 --region="${REGION:-us-central1}" --cluster="${CLUSTER:-pems-history}" \
 --properties=spark.submit.deployMode=client \
 -- --bucket "$PEMS_BUCKET" --run "$PEMS_RUN" --bundle "$PEMS_BUNDLE"
