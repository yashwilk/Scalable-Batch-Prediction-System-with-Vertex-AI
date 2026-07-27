PROJECT_ID ?= your-gcp-project-id
REGION ?= europe-west2
PIPELINE_BUCKET ?= gs://your-pipeline-bucket
PIPELINE_SA ?= fraud-pipeline-sa@$(PROJECT_ID).iam.gserviceaccount.com
MODEL_RESOURCE_NAME ?= projects/PROJECT_NUMBER/locations/$(REGION)/models/MODEL_ID

install:
	python -m pip install --upgrade pip
	python -m pip install -r requirements.txt

test:
	pytest -v

terraform-init:
	cd infrastructure && terraform init

terraform-plan:
	cd infrastructure && terraform plan

terraform-apply:
	cd infrastructure && terraform apply

compile:
	python -m pipeline.compile_pipeline

submit:
	python -m pipeline.submit_pipeline \
		--project-id=$(PROJECT_ID) \
		--region=$(REGION) \
		--pipeline-bucket=$(PIPELINE_BUCKET) \
		--service-account=$(PIPELINE_SA) \
		--model-resource-name=$(MODEL_RESOURCE_NAME)

all: test compile submit
