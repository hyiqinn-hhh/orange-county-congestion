#!/bin/bash
set -euo pipefail
: "${GCP_PROJECT:?Set the project ID}" "${PEMS_BUCKET:?Set the bucket name}"
REGION=${REGION:-us-central1}
gcloud dataproc clusters create pems-history --project="$GCP_PROJECT" --region="$REGION"   --image-version=2.2-debian12 --master-machine-type=e2-standard-4   --worker-machine-type=e2-standard-2 --num-workers=2   --master-boot-disk-size=50GB --worker-boot-disk-size=50GB   --initialization-actions="gs://$PEMS_BUCKET/code/initialize.sh"   --service-account="pems-runtime@$GCP_PROJECT.iam.gserviceaccount.com"   --scopes=cloud-platform --enable-component-gateway --public-ip-address   --delete-max-age=2h --delete-max-idle=20m   --properties='spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.instances=2,spark:spark.executor.cores=2,spark:spark.executor.memory=3g,spark:spark.driver.memory=4g,spark:spark.eventLog.enabled=true'   --labels=project=pems,role=historical --quiet
