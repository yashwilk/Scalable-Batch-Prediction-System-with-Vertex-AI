from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
    packages_to_install=[
        "google-cloud-bigquery>=3.30.0",
    ],
)
def create_features(
    project_id: str,
    source_dataset: str,
    output_dataset: str,
    batch_date: str,
    pipeline_run_id: str,
    feature_schema_version: str,
    location: str,
) -> tuple[str, int]:
    """
    Build the batch_features table for a single batch date.

    Reads orders for ``batch_date`` from ``source_dataset`` and
    writes engineered features (plus lineage columns
    pipeline_run_id and feature_schema_version) into
    ``output_dataset.batch_features``. Rows for the same
    (batch_date, pipeline_run_id) are replaced so re-runs are
    idempotent.
    """

    from google.cloud import bigquery

    client = bigquery.Client(
        project=project_id,
        location=location,
    )

    features_table = (
        f"{project_id}.{output_dataset}.batch_features"
    )
    orders_table = (
        f"{project_id}.{source_dataset}.orders"
    )

    delete_query = f"""
    DELETE FROM `{features_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    insert_query = f"""
    INSERT INTO `{features_table}`
    (
        pipeline_run_id,
        batch_date,
        order_id,
        customer_id,
        amount,
        currency,
        account_age_days,
        previous_orders,
        previous_declines,
        decline_rate,
        country_mismatch,
        device_type,
        payment_method,
        feature_schema_version
    )
    SELECT
        @pipeline_run_id AS pipeline_run_id,
        DATE(@batch_date) AS batch_date,

        order_id,
        customer_id,

        CAST(amount AS FLOAT64) AS amount,
        currency,

        GREATEST(
            TIMESTAMP_DIFF(order_timestamp, account_created_at, DAY),
            0
        ) AS account_age_days,

        COALESCE(previous_orders, 0) AS previous_orders,
        COALESCE(previous_declines, 0) AS previous_declines,

        SAFE_DIVIDE(
            COALESCE(previous_declines, 0),
            GREATEST(
                COALESCE(previous_orders, 0)
                + COALESCE(previous_declines, 0),
                1
            )
        ) AS decline_rate,

        CAST(billing_country != shipping_country AS INT64)
            AS country_mismatch,

        device_type,
        payment_method,

        @feature_schema_version AS feature_schema_version

    FROM `{orders_table}`
    WHERE DATE(order_timestamp) = DATE(@batch_date)
    """

    parameters = [
        bigquery.ScalarQueryParameter(
            "batch_date", "STRING", batch_date
        ),
        bigquery.ScalarQueryParameter(
            "pipeline_run_id", "STRING", pipeline_run_id
        ),
        bigquery.ScalarQueryParameter(
            "feature_schema_version",
            "STRING",
            feature_schema_version,
        ),
    ]

    job_config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    client.query(delete_query, job_config=job_config).result()
    client.query(insert_query, job_config=job_config).result()

    count_query = f"""
    SELECT COUNT(*) AS row_count
    FROM `{features_table}`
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

    if row_count == 0:
        raise ValueError(
            f"No orders were found for {batch_date}."
        )

    features_uri = f"bq://{features_table}"

    print(f"Feature table: {features_uri}")
    print(f"Feature row count: {row_count}")

    return features_uri, int(row_count)
