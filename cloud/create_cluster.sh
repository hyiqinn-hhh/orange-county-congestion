#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?Set the project ID}" "${PEMS_BUCKET:?Set the bucket name}"
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-pems-history}
ACCOUNT=${GCP_ACCOUNT:-$(gcloud config get-value account)}
gcloud dataproc clusters create "$CLUSTER" --project="$GCP_PROJECT" --account="$ACCOUNT" --region="$REGION" \
  --image-version=2.2-debian12 --master-machine-type=n2-standard-4 \
  --worker-machine-type=e2-standard-4 --num-workers=2 \
  --master-boot-disk-size=50GB --worker-boot-disk-size=100GB \
  --master-boot-disk-type=pd-balanced --worker-boot-disk-type=pd-balanced \
  --initialization-actions="gs://$PEMS_BUCKET/code/initialize.sh" \
  --service-account="pems-runtime@$GCP_PROJECT.iam.gserviceaccount.com" \
  --scopes=cloud-platform --enable-component-gateway --public-ip-address \
  --delete-max-age=2h --delete-max-idle=20m \
  --properties='spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.instances=2,spark:spark.executor.cores=4,spark:spark.executor.memory=6g,spark:spark.driver.memory=6g,spark:spark.eventLog.enabled=true' \
  --labels=project=pems,role=historical --quiet
