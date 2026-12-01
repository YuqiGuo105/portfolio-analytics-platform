#!/usr/bin/env bash
set -euo pipefail

# Bucket, identities and their scoped IAM are bootstrapped by an administrator.
# CI only rolls out the same tested image; it cannot broaden archive access here.
: "${IMAGE:?Set the tested aggregator image}"
PROJECT_ID=${PROJECT_ID:-portfolio-notify-prod}
REGION=${REGION:-us-central1}

gcloud run jobs deploy portfolio-analytics-maintenance \
  --project="$PROJECT_ID" --region="$REGION" --image="$IMAGE" \
  --service-account="analytics-maintenance@$PROJECT_ID.iam.gserviceaccount.com" \
  --tasks=1 --parallelism=1 --max-retries=1 --task-timeout=300s \
  --cpu=1 --memory=1Gi \
  --labels=component=analytics-maintenance,cost-profile=bounded-daily \
  --set-env-vars="ANALYTICS_MAINTENANCE_JOB=true,ANALYTICS_SITE_ID=yuqi.site,ANALYTICS_ARCHIVE_BUCKET=$PROJECT_ID-analytics-archive,JAVA_TOOL_OPTIONS=-XX:MaxRAMPercentage=65" \
  --set-secrets="SPRING_DATASOURCE_URL=SPRING_DATASOURCE_URL:latest,SPRING_DATASOURCE_USERNAME=SPRING_DATASOURCE_USERNAME:latest,SPRING_DATASOURCE_PASSWORD=SPRING_DATASOURCE_PASSWORD:latest" \
  --quiet
