from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
    packages_to_install=[
        "google-cloud-bigquery>=3.30.0",
    ],
)
def prepare_model_input(
    project_id: str,
    output_dataset: str,
    batch_date: str,
    pipeline_run_id: str,
    location: str,
) -> str:
    """
    Build the model-input table for Vertex AI Batch Prediction.

    Selects only the exact feature columns the model expects
    (plus order_id, so predictions can be joined back) from
    batch_features. Operational/lineage columns are excluded.
    Returns the bq:// URI of the model-input table.
    """

    from google.cloud import bigquery

    client = bigquery.Client(
        project=project_id,
        location=location,
    )

    features_table = (
        f"{project_id}.{output_dataset}.batch_features"
    )
    model_input_table = (
        f"{project_id}.{output_dataset}.model_input"
    )

    query = f"""
    CREATE OR REPLACE TABLE `{model_input_table}` AS
    SELECT
        order_id,
        amount,
        currency,
        payment_method,
        account_age_days,
        previous_orders,
        previous_declines,
        decline_rate,
        country_mismatch
    FROM `{features_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "batch_date", "STRING", batch_date
            ),
            bigquery.ScalarQueryParameter(
                "pipeline_run_id", "STRING", pipeline_run_id
            ),
        ]
    )

    client.query(query, job_config=job_config).result()

    model_input_uri = f"bq://{model_input_table}"

    print(f"Model input table: {model_input_uri}")

    return model_input_uri
