#!/bin/bash
# One-shot deploy: build via Cloud Build, create/update Cloud Run Job, wire scheduler.
set -euo pipefail
PROJECT=sondreskarsten-d7d14
REGION_JOB=europe-north1
REGION_SCHED=europe-west1
JOB=firm-deterioration-nace-refresh
SA=s1sfreracct@${PROJECT}.iam.gserviceaccount.com
IMAGE=europe-north1-docker.pkg.dev/${PROJECT}/brreg-pipelines/${JOB}:latest

gcloud builds submit --config cloudbuild.yaml --project "$PROJECT" .
gcloud run jobs deploy "$JOB" \
    --image "$IMAGE" \
    --region "$REGION_JOB" \
    --project "$PROJECT" \
    --service-account "$SA" \
    --memory 4Gi \
    --cpu 2 \
    --max-retries 1 \
    --task-timeout 1800
gcloud scheduler jobs create http "${JOB}-quarterly" \
    --schedule "0 8 1 1,4,7,10 *" \
    --time-zone "Europe/Oslo" \
    --location "$REGION_SCHED" \
    --uri "https://${REGION_JOB}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${PROJECT}/jobs/${JOB}:run" \
    --http-method POST \
    --oauth-service-account-email "$SA" \
    --project "$PROJECT" \
    || gcloud scheduler jobs update http "${JOB}-quarterly" \
        --schedule "0 8 1 1,4,7,10 *" \
        --location "$REGION_SCHED" \
        --project "$PROJECT"
