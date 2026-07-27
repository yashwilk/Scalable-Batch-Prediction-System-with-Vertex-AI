from kfp import dsl


@dsl.component(
    base_image="python:3.11-slim",
    packages_to_install=[
        "google-cloud-bigquery>=3.30.0",
    ],
)
def create_decisions(
    project_id: str,
    output_dataset: str,
    batch_date: str,
    pipeline_run_id: str,
    review_threshold: float,
    reject_threshold: float,
    model_resource_name: str,
    model_version: str,
    decision_rule_version: str,
    location: str,
) -> tuple[str, int]:
    """
    Convert normalized fraud probabilities into business
    decisions (APPROVE / REVIEW / REJECT) and write them into
    fraud_decisions, recording the thresholds and model +
    decision-rule lineage used.

        Low risk     -> APPROVE
        Medium risk  -> REVIEW
        High risk    -> REJECT
    """

    from google.cloud import bigquery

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

    client = bigquery.Client(
        project=project_id,
        location=location,
    )

    decisions_table = (
        f"{project_id}.{output_dataset}.fraud_decisions"
    )
    predictions_table = (
        f"{project_id}.{output_dataset}.normalized_predictions"
    )

    delete_query = f"""
    DELETE FROM `{decisions_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    insert_query = f"""
    INSERT INTO `{decisions_table}`
    (
        pipeline_run_id,
        batch_date,
        order_id,
        fraud_probability,
        decision,
        decision_reason,
        review_threshold,
        reject_threshold,
        model_resource_name,
        model_version,
        decision_rule_version,
        decision_created_at
    )
    SELECT
        @pipeline_run_id AS pipeline_run_id,
        DATE(@batch_date) AS batch_date,

        order_id,
        fraud_probability,

        CASE
            WHEN fraud_probability >= @reject_threshold
                THEN 'REJECT'
            WHEN fraud_probability >= @review_threshold
                THEN 'REVIEW'
            ELSE 'APPROVE'
        END AS decision,

        CASE
            WHEN fraud_probability >= @reject_threshold
                THEN 'Probability exceeded reject threshold'
            WHEN fraud_probability >= @review_threshold
                THEN 'Probability exceeded review threshold'
            ELSE 'Probability below review threshold'
        END AS decision_reason,

        @review_threshold AS review_threshold,
        @reject_threshold AS reject_threshold,

        @model_resource_name AS model_resource_name,
        @model_version AS model_version,

        @decision_rule_version AS decision_rule_version,

        CURRENT_TIMESTAMP() AS decision_created_at

    FROM `{predictions_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    parameters = [
        bigquery.ScalarQueryParameter(
            "batch_date", "STRING", batch_date
        ),
        bigquery.ScalarQueryParameter(
            "pipeline_run_id", "STRING", pipeline_run_id
        ),
        bigquery.ScalarQueryParameter(
            "review_threshold", "FLOAT64", review_threshold
        ),
        bigquery.ScalarQueryParameter(
            "reject_threshold", "FLOAT64", reject_threshold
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
            "decision_rule_version",
            "STRING",
            decision_rule_version,
        ),
    ]

    job_config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    client.query(delete_query, job_config=job_config).result()
    client.query(insert_query, job_config=job_config).result()

    count_query = f"""
    SELECT COUNT(*) AS decision_count
    FROM `{decisions_table}`
    WHERE batch_date = DATE(@batch_date)
      AND pipeline_run_id = @pipeline_run_id
    """

    decision_count = next(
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
    ).decision_count

    print(f"Decisions table: {decisions_table}")
    print(f"Decision count: {decision_count}")

    return decisions_table, int(decision_count)
