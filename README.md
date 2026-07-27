# Fraud Batch ML Pipeline

This project implements a batch fraud detection workflow on Google Cloud Platform using BigQuery, Vertex AI Pipelines, Cloud Build, Artifact Registry, Pub/Sub, and Terraform.

## Overview

The solution contains two main workflows:

1. Training workflow
   - Builds training data from historical orders
   - Trains a fraud classification model
   - Evaluates the model on a held-out test split
   - Registers a passing model in Vertex AI Model Registry

2. Daily batch prediction workflow
   - Reads the latest orders
   - Creates feature rows
   - Validates them
   - Runs batch prediction using the registered model
   - Generates fraud decisions and publishes alerts

---

## Architecture

### Data Sources

- BigQuery table: `commerce.orders`
- BigQuery datasets:
  - `commerce`
  - `fraud_batch`

### Main Components

- Training pipeline
- Batch prediction pipeline
- Custom training container
- Pipeline component container
- Terraform infrastructure
- Cloud Build automation

---

## Training Workflow

### High-level flow

Train model
  ↓
Evaluate on TEST
  ↓
Quality gates passed?
  ├── No → stop deployment
  └── Yes → register model

### Detailed flow

training_pipeline.py
  ↓
run_custom_training.py
  ↓
Vertex AI Custom Job
  ↓
Pull fraud-training:v1
  ↓
python -m training.train
  ↓
Read BigQuery training data
  ↓
Train model
  ↓
Write artifacts to GCS

### Registration flow

register_model
Reads evaluation_report.json.
Refuses registration unless evaluation passed.
Verifies all model artifacts in GCS.
Uploads the model to Vertex AI Model Registry.
Supports creating the first model or adding a new version.
Supports version aliases such as candidate and production.
Writes registration.json

---

## Batch Prediction Workflow

### High-level flow

1. pipeline.py
   ↓
   Defines the workflow (DAG)

2. compile_batch_prediction_pipeline.py
   ↓
   Compiles the workflow into YAML

3. batch_prediction.py
   ↓
   Submits the compiled YAML to Vertex AI

### Daily execution

Every day at 2 AM
Cloud Scheduler
  ↓
Cloud Run / Cloud Function
  ↓
batch_prediction.py

### Pipeline steps

- resolve batch date
- create features
- validate features
- prepare model input
- batch prediction
- normalize predictions
- create decisions
- publish alerts
- write pipeline run metadata

---

## Container Images

### Training image

The training container is required because `run_custom_training.py` launches training on a managed Vertex AI machine.

- Dockerfile: `containers/training/Dockerfile`
- Requirements: `containers/training/requirements.txt`

### Pipeline component image

A separate image is used for custom pipeline components.

- Dockerfile: `containers/pipeline-components/Dockerfile`
- Requirements: `containers/pipeline-components/requirements.txt`

---

## CI/CD Flow

Developer changes code
  ↓
Git push
  ↓
GitHub Actions
  ├── Ruff
  ├── Pyright
  ├── pytest
  └── Security checks
  ↓
Pull request merged into main
  ↓
Cloud Build trigger
  ↓
cloudbuild/build_training_image.yaml
  ↓
Build training Docker image
  ↓
Push image to Artifact Registry
  ↓
Vertex AI pipeline uses the image
  ↓
Train → Evaluate → Register model

---

## Infrastructure

Terraform provisions:

- Google Cloud APIs
- BigQuery datasets
- GCS buckets
- Pub/Sub topic and subscription
- IAM service accounts
- Artifact Registry repository

The infrastructure files live under:

- `batch/infrastructure/`
- `batch/infrastructure/environments/`

---

## Project Structure

```text
batch/
  containers/
    pipeline-components/
    training/
  deployment/
  infrastructure/
  pipeline/
  sql/
  tests/
  training/
```

## Daily Scheduling and Execution

### Cloud Scheduler and Cloud Run

- **Cloud Scheduler**: Decides when the process starts (2 AM Europe/London daily)
- **Cloud Run**: Receives the OIDC-authenticated request and runs the Python submission code

### Compile and Deploy

1. Compile the batch prediction pipeline to YAML:
```bash
python -m pipeline.compile_batch_prediction_pipeline
```

2. Build the Cloud Run container:
```bash
gcloud builds submit \
  --tag="europe-west2-docker.pkg.dev/PROJECT_ID/fraud-ml/fraud-batch-trigger:latest" \
  --file="scheduler_service/Dockerfile"
```

3. Deploy to Cloud Run:
```bash
gcloud run deploy fraud-batch-trigger \
  --image="europe-west2-docker.pkg.dev/PROJECT_ID/fraud-ml/fraud-batch-trigger:latest" \
  --region="europe-west2" \
  --service-account="fraud-batch-trigger@PROJECT_ID.iam.gserviceaccount.com" \
  --no-allow-unauthenticated
```

4. Create the Cloud Scheduler job:
```bash
gcloud scheduler jobs create http fraud-daily-batch-prediction \
  --location="europe-west2" \
  --schedule="0 2 * * *" \
  --time-zone="Europe/London" \
  --uri="https://fraud-batch-trigger-abc123.europe-west2.run.app/run" \
  --http-method="POST" \
  --headers="Content-Type=application/json" \
  --message-body='{}' \
  --oidc-service-account-email="fraud-batch-scheduler@PROJECT_ID.iam.gserviceaccount.com" \
  --oidc-token-audience="https://fraud-batch-trigger-abc123.europe-west2.run.app"
```

### Daily Execution Flow

02:00 Europe/London
  ↓
Cloud Scheduler
  ↓ OIDC-authenticated POST /run
Cloud Run
  ↓
submit_batch_prediction()
  ↓
Vertex AI PipelineJob.submit()
  ↓
Cloud Run returns HTTP 202
  ↓
Vertex AI executes independently
  ↓
- resolve_batch_date
- create_features
- validate_features
- prepare_model_input
- batch prediction
- normalize_predictions
- create_decisions
- publish_alerts
- write_pipeline_run

---

Install dependencies as needed for the training and pipeline scripts.

Typical Python requirements are defined under:

- `batch/pipeline/requirements.txt`
- `batch/training/07requirements.txt`

---

## Notes

- `register_model` reads `evaluation_report.json` and refuses registration unless the evaluation passed.
- `publish_alerts.py` reads flagged decisions from BigQuery and publishes Pub/Sub alerts.
- `write_pipeline_run.py` stores pipeline-execution metadata to BigQuery for logging.

---

## Next Steps

- Configure GitHub connection to Cloud Build
- Create the Cloud Build trigger for `cloudbuild/build_training_image.yaml`
- Push the repository to trigger the image build
- Submit the training and batch prediction pipelines in Vertex AI
