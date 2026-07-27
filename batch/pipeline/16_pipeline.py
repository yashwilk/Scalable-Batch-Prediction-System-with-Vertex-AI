from __future__ import annotations

from kfp import dsl
from google_cloud_pipeline_components.v1.batch_predict_job import (
    ModelBatchPredictOp,
)

from pipeline.components.create_decisions import create_decisions
from pipeline.components.create_features import create_features
from pipeline.components.normalize_predictions import normalize_predictions
from pipeline.components.prepare_model_input import prepare_model_input
from pipeline.components.resolve_batch_date import resolve_batch_date
from pipeline.components.validate_features import validate_features


@dsl.pipeline(
    name="fraud-batch-prediction-pipeline",
    description=(
        "Creates fraud features, validates them, runs Vertex AI batch "
        "prediction and converts predictions into fraud decisions."
    ),
)
def fraud_batch_prediction_pipeline(
    project_id: str,
    region: str,
    source_dataset: str,
    output_dataset: str,
    model_resource_name: str,
    batch_date_override: str = "",
    timezone_name: str = "Europe/London",
    feature_schema_version: str = "fraud_features_v1",
    prediction_schema_version: str = "fraud_predictions_v1",
    minimum_feature_rows: int = 1,
    maximum_null_rate: float = 0.05,
    machine_type: str = "n1-standard-4",
    max_replica_count: int = 2,
    review_threshold: float = 0.60,
    reject_threshold: float = 0.85,
) -> None:
    """
    Run the complete scheduled fraud batch-prediction workflow.

    Pipeline flow:

        resolve_batch_date
                ↓
        create_features
                ↓
        validate_features
                ↓
        prepare_model_input
                ↓
        Vertex AI ModelBatchPredictOp
                ↓
        normalize_predictions
                ↓
        create_decisions

    Args:
        project_id:
            Google Cloud project ID.

        region:
            Vertex AI region, such as europe-west2.

        source_dataset:
            BigQuery dataset containing source orders.

        output_dataset:
            BigQuery dataset containing features, predictions and decisions.

        model_resource_name:
            Registered Vertex AI model resource name.

            Example:
            projects/123456789/locations/europe-west2/models/123456789

        batch_date_override:
            Optional historical date for a manual backfill.

        timezone_name:
            Timezone used to calculate the normal processing date.

        feature_schema_version:
            Version of the feature transformation logic.

        prediction_schema_version:
            Version of the normalized prediction schema.

        minimum_feature_rows:
            Minimum number of feature rows required.

        maximum_null_rate:
            Maximum allowed null rate for optional feature fields.

        machine_type:
            Machine used by Vertex AI Batch Prediction.

        max_replica_count:
            Maximum number of prediction replicas.

        review_threshold:
            Probability at which an order enters manual review.

        reject_threshold:
            Probability at which an order is automatically rejected.
    """

    # ---------------------------------------------------------
    # 1. Resolve the processing date
    # ---------------------------------------------------------

    resolve_date_task = resolve_batch_date(
        timezone_name=timezone_name,
        batch_date_override=batch_date_override,
    )

    resolve_date_task.set_display_name(
        "Resolve batch date"
    )

    batch_date = resolve_date_task.output

    # For the simplified learning project, the batch date is also used
    # as the pipeline-run identifier.
    pipeline_run_id = batch_date

    # ---------------------------------------------------------
    # 2. Build model features
    # ---------------------------------------------------------

    create_features_task = create_features(
        project_id=project_id,
        source_dataset=source_dataset,
        output_dataset=output_dataset,
        batch_date=batch_date,
        pipeline_run_id=pipeline_run_id,
        feature_schema_version=feature_schema_version,
    )

    create_features_task.set_display_name(
        "Create fraud features"
    )

    create_features_task.after(resolve_date_task)

    # ---------------------------------------------------------
    # 3. Validate features
    # ---------------------------------------------------------

    validate_features_task = validate_features(
        project_id=project_id,
        output_dataset=output_dataset,
        batch_date=batch_date,
        pipeline_run_id=pipeline_run_id,
        minimum_row_count=minimum_feature_rows,
        maximum_null_rate=maximum_null_rate,
    )

    validate_features_task.set_display_name(
        "Validate fraud features"
    )

    validate_features_task.after(create_features_task)

    # ---------------------------------------------------------
    # 4. Prepare BigQuery input for the model
    # ---------------------------------------------------------

    prepare_input_task = prepare_model_input(
        project_id=project_id,
        output_dataset=output_dataset,
        batch_date=batch_date,
        pipeline_run_id=pipeline_run_id,
    )

    prepare_input_task.set_display_name(
        "Prepare model input"
    )

    prepare_input_task.after(validate_features_task)

    # ---------------------------------------------------------
    # 5. Run the actual registered model
    # ---------------------------------------------------------

    batch_prediction_task = ModelBatchPredictOp(
        project=project_id,
        location=region,
        job_display_name="fraud-batch-prediction",

        # Registered model from Vertex AI Model Registry.
        model=model_resource_name,

        # BigQuery table returned by prepare_model_input.
        bigquery_source_input_uri=prepare_input_task.output,

        instances_format="bigquery",
        predictions_format="bigquery",

        # Vertex AI creates the prediction dataset and tables.
        bigquery_destination_output_uri=(
            f"bq://{project_id}"
        ),

        # The metadata columns are not sent to model.predict().
        # Vertex AI attaches excluded columns to the prediction output.
        excluded_fields=[
            "pipeline_run_id",
            "batch_date",
            "instance_id",
            "feature_schema_version",
            "prepared_at",
        ],

        machine_type=machine_type,
        starting_replica_count=1,
        max_replica_count=max_replica_count,

        generate_explanation=False,

        labels={
            "application": "fraud-detection",
            "pipeline": "batch-prediction",
            "environment": "learning",
        },
    )

    batch_prediction_task.set_display_name(
        "Run Vertex AI fraud model"
    )

    batch_prediction_task.after(prepare_input_task)

    # ---------------------------------------------------------
    # 6. Normalize the raw model predictions
    # ---------------------------------------------------------

    normalize_predictions_task = normalize_predictions(
        project_id=project_id,
        output_dataset=output_dataset,

        # This is an artifact representing Vertex AI's generated
        # BigQuery predictions table.
        raw_prediction_table=(
            batch_prediction_task.outputs[
                "bigquery_output_table"
            ]
        ),

        batch_date=batch_date,
        pipeline_run_id=pipeline_run_id,
        model_resource_name=model_resource_name,
        feature_schema_version=feature_schema_version,
        prediction_schema_version=prediction_schema_version,
    )

    normalize_predictions_task.set_display_name(
        "Normalize model predictions"
    )

    normalize_predictions_task.after(
        batch_prediction_task
    )

    # ---------------------------------------------------------
    # 7. Convert probabilities into business decisions
    # ---------------------------------------------------------

    create_decisions_task = create_decisions(
        project_id=project_id,
        output_dataset=output_dataset,
        batch_date=batch_date,
        pipeline_run_id=pipeline_run_id,
        review_threshold=review_threshold,
        reject_threshold=reject_threshold,
    )

    create_decisions_task.set_display_name(
        "Create fraud decisions"
    )

    create_decisions_task.after(
        normalize_predictions_task
    )
