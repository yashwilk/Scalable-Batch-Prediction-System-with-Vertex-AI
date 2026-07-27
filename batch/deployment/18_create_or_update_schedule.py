from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from google.cloud import aiplatform


DEFAULT_TEMPLATE_PATH = Path(
    "build/fraud_batch_prediction_pipeline.yaml"
)

DEFAULT_LOCATION = "europe-west2"
DEFAULT_PIPELINE_DISPLAY_NAME = "fraud-batch-prediction"
DEFAULT_SCHEDULE_DISPLAY_NAME = "fraud-batch-prediction-daily"

# Daily at 2:00 AM London time.
DEFAULT_CRON = "0 2 * * *"
DEFAULT_TIMEZONE = "Europe/London"


def validate_template_path(template_path: str) -> None:
    """
    Validate the compiled pipeline template.

    Local templates must exist and use YAML or JSON.
    Remote GCS, HTTPS and Artifact Registry template URIs
    are accepted without a local file check.
    """

    remote_prefixes = (
        "gs://",
        "http://",
        "https://",
        "https://europe-kfp.pkg.dev/",
        "https://us-kfp.pkg.dev/",
        "https://asia-kfp.pkg.dev/",
    )

    if template_path.startswith(remote_prefixes):
        return

    path = Path(template_path)

    if not path.exists():
        raise FileNotFoundError(
            "Compiled pipeline template was not found: "
            f"{path.resolve()}"
        )

    if not path.is_file():
        raise ValueError(
            f"Pipeline template is not a file: {path}"
        )

    if path.suffix.lower() not in {
        ".yaml",
        ".yml",
        ".json",
    }:
        raise ValueError(
            "Pipeline template must be a YAML or JSON file. "
            f"Received: {path.suffix}"
        )

    if path.stat().st_size == 0:
        raise ValueError(
            f"Pipeline template is empty: {path}"
        )


def validate_gcs_uri(value: str, field_name: str) -> None:
    """
    Ensure that a value is a Google Cloud Storage URI.
    """

    if not value.startswith("gs://"):
        raise ValueError(
            f"{field_name} must start with 'gs://'. "
            f"Received: {value}"
        )


def validate_service_account(service_account: str) -> None:
    """
    Perform a basic service-account email validation.
    """

    if not service_account.endswith(
        ".iam.gserviceaccount.com"
    ):
        raise ValueError(
            "service_account must be a valid Google Cloud "
            "service-account email address."
        )


def validate_thresholds(
    review_threshold: float,
    reject_threshold: float,
) -> None:
    """
    Validate fraud decision thresholds.
    """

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


def build_cron_expression(
    cron: str,
    timezone_name: str,
) -> str:
    """
    Add an IANA timezone to the cron expression.

    Example:
        CRON_TZ=Europe/London 0 2 * * *
    """

    cron = cron.strip()

    if cron.startswith(("CRON_TZ=", "TZ=")):
        return cron

    return f"CRON_TZ={timezone_name} {cron}"


def build_parameter_values(
    *,
    project_id: str,
    location: str,
    source_dataset: str,
    output_dataset: str,
    model_resource_name: str,
    batch_prediction_output_uri: str,
    timezone_name: str,
    review_threshold: float,
    reject_threshold: float,
    machine_type: str,
    starting_replica_count: int,
    max_replica_count: int,
) -> dict[str, Any]:
    """
    Build parameters passed to every scheduled pipeline run.

    The parameter names must exactly match the parameters
    declared in pipeline/pipeline.py.
    """

    return {
        "project_id": project_id,
        "location": location,
        "source_dataset": source_dataset,
        "output_dataset": output_dataset,
        "model_resource_name": model_resource_name,
        "batch_prediction_output_uri": (
            batch_prediction_output_uri
        ),
        "timezone_name": timezone_name,
        "review_threshold": review_threshold,
        "reject_threshold": reject_threshold,
        "machine_type": machine_type,
        "starting_replica_count": starting_replica_count,
        "max_replica_count": max_replica_count,

        # A scheduled run should calculate its batch date at
        # execution time rather than using a fixed historical date.
        "batch_date_override": "",

        # For scheduled jobs, the scheduler and Vertex AI create
        # a unique PipelineJob resource for every execution.
        #
        # If your pipeline currently requires pipeline_run_id,
        # this static value can be combined with the resolved
        # batch date inside the pipeline.
        "pipeline_run_id": "scheduled-run",
    }


def find_existing_schedules(
    *,
    schedule_display_name: str,
) -> list[aiplatform.PipelineJobSchedule]:
    """
    Find schedules with the exact display name.
    """

    escaped_name = schedule_display_name.replace(
        '"',
        '\\"',
    )

    schedules = aiplatform.PipelineJobSchedule.list(
        filter=f'display_name="{escaped_name}"',
        order_by="create_time desc",
    )

    return list(schedules)


def delete_existing_schedules(
    schedules: list[aiplatform.PipelineJobSchedule],
) -> None:
    """
    Delete matching schedules.

    Recreating the schedule is necessary when the underlying
    pipeline YAML, parameters or service account changes because
    schedule.update() only updates schedule-level settings such
    as cron and concurrency.
    """

    for schedule in schedules:
        print(
            {
                "action": "delete_existing_schedule",
                "display_name": schedule.display_name,
                "resource_name": schedule.resource_name,
                "state": str(schedule.state),
            }
        )

        schedule.delete(sync=True)


def create_or_update_schedule(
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
    pipeline_display_name: str,
    schedule_display_name: str,
    cron: str,
    timezone_name: str = DEFAULT_TIMEZONE,
    review_threshold: float = 0.60,
    reject_threshold: float = 0.85,
    machine_type: str = "n1-standard-4",
    starting_replica_count: int = 1,
    max_replica_count: int = 2,
    max_concurrent_run_count: int = 1,
    allow_queueing: bool = False,
    enable_caching: bool = False,
    replace_existing: bool = True,
) -> aiplatform.PipelineJobSchedule:
    """
    Create or replace the recurring fraud prediction schedule.

    Creating the schedule does not immediately create a new YAML
    file. The existing compiled template is used to configure the
    recurring Vertex AI PipelineJobs.
    """

    validate_template_path(template_path)
    validate_gcs_uri(pipeline_root, "pipeline_root")
    validate_service_account(service_account)

    validate_thresholds(
        review_threshold=review_threshold,
        reject_threshold=reject_threshold,
    )

    if not batch_prediction_output_uri.startswith("bq://"):
        raise ValueError(
            "batch_prediction_output_uri must start with "
            "'bq://'. For example: "
            "'bq://my-project.fraud_raw_predictions'."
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

    if max_concurrent_run_count < 1:
        raise ValueError(
            "max_concurrent_run_count must be at least 1."
        )

    cron_expression = build_cron_expression(
        cron=cron,
        timezone_name=timezone_name,
    )

    aiplatform.init(
        project=project_id,
        location=location,
        staging_bucket=pipeline_root,
    )

    existing_schedules = find_existing_schedules(
        schedule_display_name=schedule_display_name,
    )

    if existing_schedules and not replace_existing:
        existing = existing_schedules[0]

        raise RuntimeError(
            "A schedule with this display name already exists: "
            f"{existing.resource_name}. Use --replace-existing "
            "to replace it."
        )

    if existing_schedules:
        delete_existing_schedules(existing_schedules)

    parameter_values = build_parameter_values(
        project_id=project_id,
        location=location,
        source_dataset=source_dataset,
        output_dataset=output_dataset,
        model_resource_name=model_resource_name,
        batch_prediction_output_uri=(
            batch_prediction_output_uri
        ),
        timezone_name=timezone_name,
        review_threshold=review_threshold,
        reject_threshold=reject_threshold,
        machine_type=machine_type,
        starting_replica_count=starting_replica_count,
        max_replica_count=max_replica_count,
    )

    pipeline_job = aiplatform.PipelineJob(
        display_name=pipeline_display_name,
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
            "trigger": "schedule",
        },
    )

    pipeline_schedule = aiplatform.PipelineJobSchedule(
        pipeline_job=pipeline_job,
        display_name=schedule_display_name,
    )

    print(
        {
            "action": "create_pipeline_schedule",
            "project_id": project_id,
            "location": location,
            "schedule_display_name": schedule_display_name,
            "pipeline_display_name": pipeline_display_name,
            "template_path": template_path,
            "cron": cron_expression,
            "service_account": service_account,
            "max_concurrent_run_count": (
                max_concurrent_run_count
            ),
            "allow_queueing": allow_queueing,
        }
    )

    pipeline_schedule.create(
        cron=cron_expression,
        allow_queueing=allow_queueing,
        max_concurrent_run_count=(
            max_concurrent_run_count
        ),
        service_account=service_account,
    )

    print(
        {
            "status": "schedule_created",
            "resource_name": pipeline_schedule.resource_name,
            "display_name": pipeline_schedule.display_name,
            "cron": pipeline_schedule.cron,
            "state": str(pipeline_schedule.state),
        }
    )

    return pipeline_schedule


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Create or replace the recurring Vertex AI fraud "
            "batch prediction pipeline schedule."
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
        help=f"Vertex AI region. Default: {DEFAULT_LOCATION}",
    )

    parser.add_argument(
        "--template-path",
        default=str(DEFAULT_TEMPLATE_PATH),
        help=(
            "Compiled pipeline YAML or JSON path. "
            f"Default: {DEFAULT_TEMPLATE_PATH}"
        ),
    )

    parser.add_argument(
        "--pipeline-root",
        required=True,
        help=(
            "GCS pipeline artifacts location, for example "
            "gs://my-project-pipeline-artifacts/fraud-batch."
        ),
    )

    parser.add_argument(
        "--service-account",
        required=True,
        help="Service account used by scheduled pipeline runs.",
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
            "Full Vertex AI model resource name, for example "
            "projects/123456789/locations/europe-west2/"
            "models/987654321."
        ),
    )

    parser.add_argument(
        "--batch-prediction-output-uri",
        required=True,
        help=(
            "BigQuery destination URI, for example "
            "bq://my-project.fraud_raw_predictions."
        ),
    )

    parser.add_argument(
        "--pipeline-display-name",
        default=DEFAULT_PIPELINE_DISPLAY_NAME,
        help=(
            "Display name assigned to pipeline executions. "
            f"Default: {DEFAULT_PIPELINE_DISPLAY_NAME}"
        ),
    )

    parser.add_argument(
        "--schedule-display-name",
        default=DEFAULT_SCHEDULE_DISPLAY_NAME,
        help=(
            "Unique schedule display name. "
            f"Default: {DEFAULT_SCHEDULE_DISPLAY_NAME}"
        ),
    )

    parser.add_argument(
        "--cron",
        default=DEFAULT_CRON,
        help=(
            "Unix cron expression. "
            f"Default: '{DEFAULT_CRON}'"
        ),
    )

    parser.add_argument(
        "--timezone-name",
        default=DEFAULT_TIMEZONE,
        help=(
            "IANA timezone used by the cron schedule. "
            f"Default: {DEFAULT_TIMEZONE}"
        ),
    )

    parser.add_argument(
        "--review-threshold",
        type=float,
        default=0.60,
    )

    parser.add_argument(
        "--reject-threshold",
        type=float,
        default=0.85,
    )

    parser.add_argument(
        "--machine-type",
        default="n1-standard-4",
    )

    parser.add_argument(
        "--starting-replica-count",
        type=int,
        default=1,
    )

    parser.add_argument(
        "--max-replica-count",
        type=int,
        default=2,
    )

    parser.add_argument(
        "--max-concurrent-run-count",
        type=int,
        default=1,
        help=(
            "Maximum number of pipeline executions that may "
            "run concurrently."
        ),
    )

    parser.add_argument(
        "--allow-queueing",
        action="store_true",
        help=(
            "Queue a scheduled run when another run is still "
            "active."
        ),
    )

    parser.add_argument(
        "--enable-caching",
        action="store_true",
        help="Enable Vertex AI pipeline component caching.",
    )

    parser.add_argument(
        "--replace-existing",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Replace schedules with the same display name. "
            "Enabled by default."
        ),
    )

    return parser.parse_args()


def main() -> None:
    args = parse_arguments()

    create_or_update_schedule(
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
        pipeline_display_name=args.pipeline_display_name,
        schedule_display_name=args.schedule_display_name,
        cron=args.cron,
        timezone_name=args.timezone_name,
        review_threshold=args.review_threshold,
        reject_threshold=args.reject_threshold,
        machine_type=args.machine_type,
        starting_replica_count=args.starting_replica_count,
        max_replica_count=args.max_replica_count,
        max_concurrent_run_count=(
            args.max_concurrent_run_count
        ),
        allow_queueing=args.allow_queueing,
        enable_caching=args.enable_caching,
        replace_existing=args.replace_existing,
    )


if __name__ == "__main__":
    main()
