#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?}" "${PEMS_BUCKET:?}" "${PEMS_RUN:?}"
gcloud dataproc jobs submit pyspark "gs://$PEMS_BUCKET/code/history_job.py"  --project="$GCP_PROJECT" --region="${REGION:-us-central1}" --cluster=pems-history  --properties=spark.submit.deployMode=client  -- --bucket "$PEMS_BUCKET" --run "$PEMS_RUN"
