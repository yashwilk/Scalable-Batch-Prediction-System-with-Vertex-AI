from __future__ import annotations

import argparse
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google.cloud import aiplatform


DEFAULT_TEMPLATE_PATH = Path(
    "build/fraud_batch_prediction_pipeline.yaml"
)

DEFAULT_LOCATION = "europe-west2"
DEFAULT_DISPLAY_NAME = "fraud-batch-prediction"
DEFAULT_TIMEZONE = "Europe/London"


def create_job_id(prefix: str) -> str:
    """
    Create a unique Vertex AI PipelineJob ID.

    Vertex AI job IDs should contain lowercase letters,
    numbers and hyphens.

    Example:
        fraud-batch-prediction-20260722-183045
    """

    cleaned_prefix = re.sub(
        pattern=r"[^a-z0-9-]+",
        repl="-",
        string=prefix.lower(),
    ).strip("-")

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d-%H%M%S"
    )

    return f"{cleaned_prefix}-{timestamp}"


def validate_gcs_uri(value: str, argument_name: str) -> None:
    """
    Validate that a value is a Google Cloud Storage URI.
    """

    if not value.startswith("gs://"):
        raise ValueError(
            f"{argument_name} must start with 'gs://'. "
            f"Received: {value}"
        )


def validate_template_path(template_path: str) -> None:
    """
    Validate the pipeline template.

    Local YAML/JSON files must exist. Remote template paths such
    as GCS and Artifact Registry URIs are accepted without a local
    file existence check.
    """

    supported_remote_prefixes = (
        "gs://",
        "http://",
        "https://",
    )

    if template_path.startswith(supported_remote_prefixes):
        return

    local_path = Path(template_path)

    if not local_path.exists():
        raise FileNotFoundError(
            "Compiled pipeline template was not found: "
            f"{local_path.resolve()}"
        )

    if not local_path.is_file():
        raise ValueError(
            f"Pipeline template is not a file: {local_path}"
        )

    supported_suffixes = {
        ".yaml",
        ".yml",
        ".json",
    }

    if local_path.suffix.lower() not in supported_suffixes:
        raise ValueError(
            "Pipeline template must be YAML or JSON. "
            f"Received: {local_path.suffix}"
        )

    if local_path.stat().st_size == 0:
        raise ValueError(
            f"Pipeline template is empty: {local_path}"
        )


def build_parameter_values(
    project_id: str,
    location: str,
    source_dataset: str,
    output_dataset: str,
    model_resource_name: str,
    batch_prediction_output_uri: str,
    pipeline_run_id: str,
    batch_date_override: str,
    timezone_name: str,
    review_threshold: float,
    reject_threshold: float,
    machine_type: str,
    starting_replica_count: int,
    max_replica_count: int,
) -> dict[str, Any]:
    """
    Build the runtime parameters passed into the compiled pipeline.

    The names in this dictionary must exactly match the parameters
    declared in pipeline/pipeline.py.
    """

    parameter_values: dict[str, Any] = {
        "project_id": project_id,
        "location": location,
        "source_dataset": source_dataset,
        "output_dataset": output_dataset,
        "model_resource_name": model_resource_name,
        "batch_prediction_output_uri": batch_prediction_output_uri,
        "pipeline_run_id": pipeline_run_id,
        "timezone_name": timezone_name,
        "review_threshold": review_threshold,
        "reject_threshold": reject_threshold,
        "machine_type": machine_type,
        "starting_replica_count": starting_replica_count,
        "max_replica_count": max_replica_count,
    }

    # An empty override means the pipeline resolves the normal
    # scheduled batch date, usually yesterday.
    if batch_date_override:
        parameter_values["batch_date_override"] = (
            batch_date_override
        )

    return parameter_values


def deploy_pipeline(
    *,
    project_id: str,
    location: str,
    template_path: str,
    pipeline_root: str,
    service_account: str,
    source_dataset: str,
    output_dataset: str,
    model_resource_name: str,
    batch_prediction_output_uri: str,
    display_name: str,
    batch_date_override: str = "",
    timezone_name: str = DEFAULT_TIMEZONE,
    review_threshold: float = 0.60,
    reject_threshold: float = 0.85,
    machine_type: str = "n1-standard-4",
    starting_replica_count: int = 1,
    max_replica_count: int = 2,
    enable_caching: bool = False,
    wait: bool = False,
) -> aiplatform.PipelineJob:
    """
    Submit one fraud batch prediction pipeline run to Vertex AI.

    Args:
        project_id:
            Google Cloud project ID.

        location:
            Vertex AI region, such as europe-west2.

        template_path:
            Local path or remote URI of the compiled YAML/JSON
            pipeline template.

        pipeline_root:
            GCS location for pipeline artifacts.

        service_account:
            Service account used by the pipeline components.

        source_dataset:
            BigQuery dataset containing source order data.

        output_dataset:
            BigQuery dataset containing features, predictions
            and decisions.

        model_resource_name:
            Full Vertex AI model resource name.

        batch_prediction_output_uri:
            BigQuery URI used by Vertex AI Batch Prediction.

        display_name:
            Human-readable Vertex AI pipeline job name.

        batch_date_override:
            Optional manual processing date in YYYY-MM-DD format.

        timezone_name:
            Timezone used to resolve the default batch date.

        review_threshold:
            Fraud probability at which manual review begins.

        reject_threshold:
            Fraud probability at which rejection begins.

        machine_type:
            Machine type used by Vertex AI Batch Prediction.

        starting_replica_count:
            Initial number of batch prediction replicas.

        max_replica_count:
            Maximum number of batch prediction replicas.

        enable_caching:
            Whether Vertex AI pipeline task caching is enabled.

        wait:
            Whether this script waits until the pipeline completes.

    Returns:
        The submitted Vertex AI PipelineJob.
    """

    validate_template_path(template_path)
    validate_gcs_uri(pipeline_root, "pipeline_root")

    if batch_prediction_output_uri.startswith("gs://"):
        raise ValueError(
            "batch_prediction_output_uri should be a BigQuery URI "
            "for this pipeline, for example "
            "'bq://project.dataset'."
        )

    if not batch_prediction_output_uri.startswith("bq://"):
        raise ValueError(
            "batch_prediction_output_uri must start with 'bq://'. "
            f"Received: {batch_prediction_output_uri}"
        )

    if not service_account.endswith(
        ".iam.gserviceaccount.com"
    ):
        raise ValueError(
            "service_account must be a valid Google Cloud "
            "service-account email address."
        )

    if not 0 <= review_threshold <= 1:
        raise ValueError(
            "review_threshold must be between 0 and 1."
        )

    if not 0 <= reject_threshold <= 1:
        raise ValueError(
            "reject_threshold must be between 0 and 1."
        )

    if review_threshold >= reject_threshold:
        raise ValueError(
            "review_threshold must be lower than "
            "reject_threshold."
        )

    if starting_replica_count < 1:
        raise ValueError(
            "starting_replica_count must be at least 1."
        )

    if max_replica_count < starting_replica_count:
        raise ValueError(
            "max_replica_count cannot be lower than "
            "starting_replica_count."
        )

    job_id = create_job_id(display_name)

    # For this learning project, the job ID also becomes the
    # pipeline run identifier stored in BigQuery.
    pipeline_run_id = job_id

    parameter_values = build_parameter_values(
        project_id=project_id,
        location=location,
        source_dataset=source_dataset,
        output_dataset=output_dataset,
        model_resource_name=model_resource_name,
        batch_prediction_output_uri=(
            batch_prediction_output_uri
        ),
        pipeline_run_id=pipeline_run_id,
        batch_date_override=batch_date_override,
        timezone_name=timezone_name,
        review_threshold=review_threshold,
        reject_threshold=reject_threshold,
        machine_type=machine_type,
        starting_replica_count=starting_replica_count,
        max_replica_count=max_replica_count,
    )

    aiplatform.init(
        project=project_id,
        location=location,
        staging_bucket=pipeline_root,
    )

    pipeline_job = aiplatform.PipelineJob(
        display_name=display_name,
        job_id=job_id,
        template_path=template_path,
        pipeline_root=pipeline_root,
        parameter_values=parameter_values,
        enable_caching=enable_caching,
        project=project_id,
        location=location,
        failure_policy="fast",
        labels={
            "application": "fraud-detection",
            "pipeline-type": "batch-prediction",
            "managed-by": "python",
        },
    )

    print(
        {
            "action": "submit_pipeline",
            "project_id": project_id,
            "location": location,
            "display_name": display_name,
            "job_id": job_id,
            "template_path": template_path,
            "pipeline_root": pipeline_root,
            "service_account": service_account,
            "batch_date_override": (
                batch_date_override or None
            ),
            "enable_caching": enable_caching,
            "wait": wait,
        }
    )

    pipeline_job.submit(
        service_account=service_account,
    )

    print(
        {
            "status": "submitted",
            "job_id": job_id,
            "resource_name": pipeline_job.resource_name,
            "pipeline_run_id": pipeline_run_id,
        }
    )

    if wait:
        print(
            "Waiting for the Vertex AI pipeline run to finish..."
        )

        pipeline_job.wait()

        print(
            {
                "status": str(pipeline_job.state),
                "resource_name": pipeline_job.resource_name,
                "has_failed": pipeline_job.has_failed,
            }
        )

        if pipeline_job.has_failed:
            raise RuntimeError(
                "The Vertex AI pipeline execution failed. "
                f"Resource: {pipeline_job.resource_name}"
            )

    return pipeline_job


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Submit one fraud batch prediction pipeline run "
            "to Vertex AI."
        )
    )

    parser.add_argument(
        "--project-id",
        required=True,
        help="Google Cloud project ID.",
    )

    parser.add_argument(
        "--location",
        default=DEFAULT_LOCATION,
        help=(
            "Vertex AI region. "
            f"Default: {DEFAULT_LOCATION}"
        ),
    )

    parser.add_argument(
        "--template-path",
        default=str(DEFAULT_TEMPLATE_PATH),
        help=(
            "Local path or remote URI of the compiled pipeline "
            f"template. Default: {DEFAULT_TEMPLATE_PATH}"
        ),
    )

    parser.add_argument(
        "--pipeline-root",
        required=True,
        help=(
            "GCS directory for pipeline artifacts, for example "
            "gs://my-project-pipeline-artifacts/fraud-batch."
        ),
    )

    parser.add_argument(
        "--service-account",
        required=True,
        help=(
            "Service account used by the pipeline, for example "
            "fraud-pipeline@my-project.iam.gserviceaccount.com."
        ),
    )

    parser.add_argument(
        "--source-dataset",
        required=True,
        help="BigQuery source dataset name.",
    )

    parser.add_argument(
        "--output-dataset",
        required=True,
        help="BigQuery output dataset name.",
    )

    parser.add_argument(
        "--model-resource-name",
        required=True,
        help=(
            "Full registered Vertex AI model resource name, "
            "for example projects/123456/locations/europe-west2/"
            "models/123456789."
        ),
    )

    parser.add_argument(
        "--batch-prediction-output-uri",
        required=True,
        help=(
            "BigQuery destination URI for raw predictions, "
            "for example bq://my-project.fraud_predictions."
        ),
    )

    parser.add_argument(
        "--display-name",
        default=DEFAULT_DISPLAY_NAME,
        help=(
            "Pipeline job display name. "
            f"Default: {DEFAULT_DISPLAY_NAME}"
        ),
    )

    parser.add_argument(
        "--batch-date-override",
        default="",
        help=(
            "Optional manual batch date in YYYY-MM-DD format. "
            "Leave empty to let the pipeline resolve the date."
        ),
    )

    parser.add_argument(
        "--timezone-name",
        default=DEFAULT_TIMEZONE,
        help=(
            "Timezone used when resolving the default batch date. "
            f"Default: {DEFAULT_TIMEZONE}"
        ),
    )

    parser.add_argument(
        "--review-threshold",
        type=float,
        default=0.60,
        help="Fraud probability threshold for manual review.",
    )

    parser.add_argument(
        "--reject-threshold",
        type=float,
        default=0.85,
        help="Fraud probability threshold for rejection.",
    )

    parser.add_argument(
        "--machine-type",
        default="n1-standard-4",
        help=(
            "Vertex AI Batch Prediction machine type. "
            "Default: n1-standard-4"
        ),
    )

    parser.add_argument(
        "--starting-replica-count",
        type=int,
        default=1,
        help="Initial number of batch prediction replicas.",
    )

    parser.add_argument(
        "--max-replica-count",
        type=int,
        default=2,
        help="Maximum number of batch prediction replicas.",
    )

    parser.add_argument(
        "--enable-caching",
        action="store_true",
        help="Enable Vertex AI pipeline task caching.",
    )

    parser.add_argument(
        "--wait",
        action="store_true",
        help=(
            "Wait for the pipeline to complete before exiting."
        ),
    )

    return parser.parse_args()


def main() -> None:
    args = parse_arguments()

    deploy_pipeline(
        project_id=args.project_id,
        location=args.location,
        template_path=args.template_path,
        pipeline_root=args.pipeline_root,
        service_account=args.service_account,
        source_dataset=args.source_dataset,
        output_dataset=args.output_dataset,
        model_resource_name=args.model_resource_name,
        batch_prediction_output_uri=(
            args.batch_prediction_output_uri
        ),
        display_name=args.display_name,
        batch_date_override=args.batch_date_override,
        timezone_name=args.timezone_name,
        review_threshold=args.review_threshold,
        reject_threshold=args.reject_threshold,
        machine_type=args.machine_type,
        starting_replica_count=args.starting_replica_count,
        max_replica_count=args.max_replica_count,
        enable_caching=args.enable_caching,
        wait=args.wait,
    )


if __name__ == "__main__":
    main()
