from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
    packages_to_install=[
        "google-cloud-bigquery>=3.30.0",
    ],
)
def validate_features(
    project_id: str,
    output_dataset: str,
    batch_date: str,
    pipeline_run_id: str,
    expected_row_count: int,
    location: str,
) -> str:
    """
    Validate the batch_features rows produced for this run.

    Runs completeness and range checks scoped to
    (batch_date, pipeline_run_id) and fails the pipeline if any
    critical check fails. Returns a JSON validation report.
    """

    import json

    from google.cloud import bigquery

    client = bigquery.Client(
        project=project_id,
        location=location,
    )

    features_table = (
        f"{project_id}.{output_dataset}.batch_features"
    )

    validation_query = f"""
    SELECT
        COUNT(*) AS total_rows,
        COUNTIF(order_id IS NULL) AS missing_order_ids,
        COUNTIF(customer_id IS NULL) AS missing_customer_ids,
        COUNTIF(amount IS NULL) AS missing_amounts,
        COUNTIF(amount < 0) AS negative_amounts,
        COUNTIF(account_age_days < 0) AS negative_account_ages,
        COUNTIF(decline_rate < 0 OR decline_rate > 1)
            AS invalid_decline_rates,
        COUNT(*) - COUNT(DISTINCT order_id)
            AS duplicate_order_ids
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

    result = next(
        iter(
            client.query(
                validation_query, job_config=job_config
            ).result()
        )
    )

    report = {
        "batch_date": batch_date,
        "pipeline_run_id": pipeline_run_id,
        "expected_row_count": expected_row_count,
        "total_rows": result.total_rows,
        "missing_order_ids": result.missing_order_ids,
        "missing_customer_ids": result.missing_customer_ids,
        "missing_amounts": result.missing_amounts,
        "negative_amounts": result.negative_amounts,
        "negative_account_ages": result.negative_account_ages,
        "invalid_decline_rates": result.invalid_decline_rates,
        "duplicate_order_ids": result.duplicate_order_ids,
    }

    print(json.dumps(report, indent=2))

    errors: list[str] = []

    if result.total_rows == 0:
        errors.append("Feature table contains zero rows.")
    if result.total_rows != expected_row_count:
        errors.append("Feature row count mismatch.")
    if result.missing_order_ids > 0:
        errors.append("Missing order IDs.")
    if result.missing_customer_ids > 0:
        errors.append("Missing customer IDs.")
    if result.missing_amounts > 0:
        errors.append("Missing amounts.")
    if result.negative_amounts > 0:
        errors.append("Negative amounts.")
    if result.negative_account_ages > 0:
        errors.append("Negative account ages.")
    if result.invalid_decline_rates > 0:
        errors.append("Invalid decline rates.")
    if result.duplicate_order_ids > 0:
        errors.append("Duplicate order IDs.")

    if errors:
        raise ValueError(
            "Feature validation failed: " + " ".join(errors)
        )

    return json.dumps(report)
