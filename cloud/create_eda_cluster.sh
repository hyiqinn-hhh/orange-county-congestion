#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?Set the project ID}" "${PEMS_BUCKET:?Set the bucket name}"
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-pems-eda}
ACCOUNT=${GCP_ACCOUNT:-$(gcloud config get-value account)}
gcloud dataproc clusters create "$CLUSTER" --project="$GCP_PROJECT" --account="$ACCOUNT" --region="$REGION" \
  --image-version=2.2-debian12 --master-machine-type=e2-standard-2 \
  --worker-machine-type=e2-standard-2 --num-workers=2 \
  --master-boot-disk-size=50GB --worker-boot-disk-size=50GB \
  --master-boot-disk-type=pd-balanced --worker-boot-disk-type=pd-balanced \
  --service-account="pems-runtime@$GCP_PROJECT.iam.gserviceaccount.com" \
  --scopes=cloud-platform --enable-component-gateway --public-ip-address \
  --delete-max-age=2h --delete-max-idle=20m \
  --properties='spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.instances=2,spark:spark.executor.cores=2,spark:spark.executor.memory=3g,spark:spark.driver.memory=2g,spark:spark.sql.shuffle.partitions=32,spark:spark.eventLog.enabled=true' \
  --labels=project=pems,role=eda --quiet
