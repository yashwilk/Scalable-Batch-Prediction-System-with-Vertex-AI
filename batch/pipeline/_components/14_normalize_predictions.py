from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
    packages_to_install=[
        "google-cloud-bigquery>=3.30.0",
    ],
)
def normalize_predictions(
    project_id: str,
    output_dataset: str,
    batch_date: str,
    pipeline_run_id: str,
    prediction_source_table: str,
    model_resource_name: str,
    model_display_name: str,
    model_version: str,
    feature_schema_version: str,
    prediction_schema_version: str,
    location: str,
) -> tuple[str, int]:
    """
    Read the Vertex AI Batch Prediction output table and write a
    cleaned, typed row per order into normalized_predictions.

    Vertex generates its own output table (passed in as
    ``prediction_source_table``). Its schema carries the original
    instance columns plus a ``prediction`` field; this component
    extracts order_id and the fraud probability and stamps the
    model + schema lineage.
    """

    from google.cloud import bigquery

    client = bigquery.Client(
        project=project_id,
        location=location,
    )

    clean_source = prediction_source_table.replace("bq://", "")
    destination_table = (
        f"{project_id}.{output_dataset}.normalized_predictions"
    )

    delete_query = f"""
    DELETE FROM `{destination_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    insert_query = f"""
    INSERT INTO `{destination_table}`
    (
        pipeline_run_id,
        batch_date,
        order_id,
        fraud_probability,
        predicted_class,
        model_resource_name,
        model_version,
        model_display_name,
        feature_schema_version,
        prediction_schema_version,
        prediction_timestamp,
        raw_prediction_json
    )
    SELECT
        @pipeline_run_id AS pipeline_run_id,
        DATE(@batch_date) AS batch_date,

        order_id,

        CAST(
            JSON_VALUE(
                TO_JSON_STRING(prediction),
                '$.fraud_probability'
            ) AS FLOAT64
        ) AS fraud_probability,

        SAFE_CAST(
            JSON_VALUE(
                TO_JSON_STRING(prediction),
                '$.predicted_class'
            ) AS INT64
        ) AS predicted_class,

        @model_resource_name AS model_resource_name,
        @model_version AS model_version,
        @model_display_name AS model_display_name,

        @feature_schema_version AS feature_schema_version,
        @prediction_schema_version AS prediction_schema_version,

        CURRENT_TIMESTAMP() AS prediction_timestamp,

        TO_JSON(prediction) AS raw_prediction_json

    FROM `{clean_source}`
    """

    parameters = [
        bigquery.ScalarQueryParameter(
            "batch_date", "STRING", batch_date
        ),
        bigquery.ScalarQueryParameter(
            "pipeline_run_id", "STRING", pipeline_run_id
        ),
        bigquery.ScalarQueryParameter(
            "model_resource_name",
            "STRING",
            model_resource_name,
        ),
        bigquery.ScalarQueryParameter(
            "model_version", "STRING", model_version
        ),
        bigquery.ScalarQueryParameter(
            "model_display_name",
            "STRING",
            model_display_name,
        ),
        bigquery.ScalarQueryParameter(
            "feature_schema_version",
            "STRING",
            feature_schema_version,
        ),
        bigquery.ScalarQueryParameter(
            "prediction_schema_version",
            "STRING",
            prediction_schema_version,
        ),
    ]

    job_config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    client.query(delete_query, job_config=job_config).result()
    client.query(insert_query, job_config=job_config).result()

    count_query = f"""
    SELECT COUNT(*) AS row_count
    FROM `{destination_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    row_count = next(
        iter(
            client.query(
                count_query,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter(
                            "batch_date", "STRING", batch_date
                        ),
                        bigquery.ScalarQueryParameter(
                            "pipeline_run_id",
                            "STRING",
                            pipeline_run_id,
                        ),
                    ]
                ),
            ).result()
        )
    ).row_count

    print(f"Normalized predictions: {destination_table}")
    print(f"Normalized row count: {row_count}")

    return destination_table, int(row_count)
