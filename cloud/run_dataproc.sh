#!/bin/bash
# Run the Spark job on a Dataproc cluster, copy the small marts home, delete the cluster.
# Usage:  PROJECT=my-project BUCKET=my-bucket bash cloud/run_dataproc.sh
# Defaults fit an 8-vCPU free-trial quota: 1 master + 3 workers, 2 vCPU each.
# More quota? WORKERS=4 MACHINE=e2-standard-4 runs about 3x faster.
set -euo pipefail
: "${PROJECT:?set PROJECT}"; : "${BUCKET:?set BUCKET}"
REGION=${REGION:-us-central1}
CLUSTER=${CLUSTER:-gap-cluster}
WORKERS=${WORKERS:-3}
MACHINE=${MACHINE:-e2-standard-2}
START=${START:-2025-07-07}     # a Monday, before GitHub's Oct 2025 payload change
DAYS=${DAYS:-56}               # 2 full 4-week windows
HOURS=${HOURS:-}               # optional sample, e.g. HOURS="0 2 4 6 8 10 12 14 16 18 20 22" halves the run time

gcloud config set project "$PROJECT"
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com
gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 || gcloud storage buckets create "gs://$BUCKET" --location="$REGION"

# Dataproc workers have no public IP, so they need Cloud NAT to download from data.gharchive.org
gcloud compute routers describe gap-nat-router --region "$REGION" >/dev/null 2>&1 || \
  gcloud compute routers create gap-nat-router --network default --region "$REGION"
gcloud compute routers nats describe gap-nat --router gap-nat-router --region "$REGION" >/dev/null 2>&1 || \
  gcloud compute routers nats create gap-nat --router gap-nat-router --region "$REGION" \
    --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges

if ! gcloud dataproc clusters describe "$CLUSTER" --region "$REGION" >/dev/null 2>&1; then
  gcloud dataproc clusters create "$CLUSTER" --region "$REGION" \
    --image-version 2.2-debian12 \
    --master-machine-type "$MACHINE" --worker-machine-type "$MACHINE" --num-workers "$WORKERS" \
    --master-boot-disk-size 100 --worker-boot-disk-size 100 \
    --enable-component-gateway \
    --max-idle 30m          # safety: the cluster deletes itself after 30 idle minutes
fi

time gcloud dataproc jobs submit pyspark spark/gharchive_job.py \
  --cluster "$CLUSTER" --region "$REGION" \
  -- --start "$START" --days "$DAYS" --out "gs://$BUCKET/gap" ${HOURS:+--hours $HOURS}

mkdir -p data/spark_out
gcloud storage cp -r "gs://$BUCKET/gap/marts" "gs://$BUCKET/gap/eda" data/spark_out/
gcloud storage du -s "gs://$BUCKET/gap/events"
echo "Marts copied to data/spark_out/. Delete the cluster when done:"
echo "  gcloud dataproc clusters delete $CLUSTER --region $REGION --quiet"
