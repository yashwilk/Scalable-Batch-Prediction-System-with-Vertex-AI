from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from google.cloud import bigquery


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_SQL_FILE = (
    PROJECT_ROOT
    / "sql"
    / "create_fraud_training_dataset.sql"
)

DEFAULT_LOCATION = "europe-west2"
DEFAULT_SOURCE_TABLE = "orders"
DEFAULT_OUTPUT_TABLE = "fraud_training_dataset"
DEFAULT_FEATURE_SCHEMA_VERSION = "v1"


@dataclass(frozen=True)
class TrainingDatasetConfig:
    """
    Configuration for creating the fraud training dataset.
    """

    project_id: str
    source_dataset: str
    output_dataset: str
    source_table: str
    output_table: str
    location: str
    training_start_date: str
    training_end_date: str
    validation_days: int
    test_days: int
    feature_schema_version: str
    minimum_previous_orders: int
    replace_existing: bool
    sql_file: Path

    @property
    def source_table_id(self) -> str:
        return (
            f"{self.project_id}."
            f"{self.source_dataset}."
            f"{self.source_table}"
        )

    @property
    def output_table_id(self) -> str:
        return (
            f"{self.project_id}."
            f"{self.output_dataset}."
            f"{self.output_table}"
        )


def validate_identifier(
    value: str,
    field_name: str,
) -> None:
    """
    Validate a BigQuery project, dataset or table identifier.
    """

    pattern = re.compile(r"^[A-Za-z0-9_-]+$")

    if not pattern.fullmatch(value):
        raise ValueError(
            f"{field_name} contains unsupported characters: "
            f"{value}"
        )


def validate_iso_date(
    value: str,
    field_name: str,
) -> None:
    """
    Validate a date in YYYY-MM-DD format.
    """

    try:
        date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"{field_name} must use YYYY-MM-DD format. "
            f"Received: {value}"
        ) from exc


def validate_sql_file(sql_file: Path) -> None:
    """
    Validate that the SQL template exists and is readable.
    """

    if not sql_file.exists():
        raise FileNotFoundError(
            f"SQL file was not found: {sql_file}"
        )

    if not sql_file.is_file():
        raise ValueError(
            f"SQL path is not a file: {sql_file}"
        )

    if sql_file.suffix.lower() != ".sql":
        raise ValueError(
            "Training dataset query must be a .sql file."
        )

    if sql_file.stat().st_size == 0:
        raise ValueError(
            f"SQL file is empty: {sql_file}"
        )


def validate_config(
    config: TrainingDatasetConfig,
) -> None:
    """
    Validate configuration before running BigQuery.
    """

    validate_identifier(
        config.project_id,
        "project_id",
    )

    validate_identifier(
        config.source_dataset,
        "source_dataset",
    )

    validate_identifier(
        config.output_dataset,
        "output_dataset",
    )

    validate_identifier(
        config.source_table,
        "source_table",
    )

    validate_identifier(
        config.output_table,
        "output_table",
    )

    validate_iso_date(
        config.training_start_date,
        "training_start_date",
    )

    validate_iso_date(
        config.training_end_date,
        "training_end_date",
    )

    validate_sql_file(config.sql_file)

    start_date = date.fromisoformat(
        config.training_start_date
    )

    end_date = date.fromisoformat(
        config.training_end_date
    )

    if start_date >= end_date:
        raise ValueError(
            "training_start_date must be earlier than "
            "training_end_date."
        )

    if config.validation_days < 1:
        raise ValueError(
            "validation_days must be at least 1."
        )

    if config.test_days < 1:
        raise ValueError(
            "test_days must be at least 1."
        )

    total_days = (end_date - start_date).days

    holdout_days = (
        config.validation_days
        + config.test_days
    )

    if holdout_days >= total_days:
        raise ValueError(
            "Validation and test periods must be shorter "
            "than the complete training date range."
        )

    if config.minimum_previous_orders < 0:
        raise ValueError(
            "minimum_previous_orders cannot be negative."
        )


def ensure_dataset_exists(
    client: bigquery.Client,
    *,
    project_id: str,
    dataset_name: str,
    location: str,
) -> None:
    """
    Create the destination dataset if it does not exist.
    """

    dataset_id = f"{project_id}.{dataset_name}"

    dataset = bigquery.Dataset(dataset_id)
    dataset.location = location

    client.create_dataset(
        dataset,
        exists_ok=True,
    )


def check_source_table_exists(
    client: bigquery.Client,
    source_table_id: str,
) -> None:
    """
    Confirm that the source BigQuery table exists.
    """

    try:
        client.get_table(source_table_id)
    except Exception as exc:
        raise RuntimeError(
            "Source BigQuery table does not exist or cannot "
            f"be accessed: {source_table_id}"
        ) from exc


def validate_source_columns(
    client: bigquery.Client,
    source_table_id: str,
) -> None:
    """
    Ensure the source table has the required fields.
    """

    required_columns = {
        "order_id",
        "customer_id",
        "order_timestamp",
        "amount",
        "account_age_days",
        "previous_orders",
        "previous_declines",
        "billing_country",
        "shipping_country",
        "device_type",
        "payment_method",
        "is_fraud",
    }

    table = client.get_table(source_table_id)

    available_columns = {
        field.name
        for field in table.schema
    }

    missing_columns = (
        required_columns - available_columns
    )

    if missing_columns:
        missing = ", ".join(
            sorted(missing_columns)
        )

        raise RuntimeError(
            "The source table is missing required columns: "
            f"{missing}"
        )


def load_training_query(
    *,
    sql_file: Path,
    source_table_id: str,
) -> str:
    """
    Load the SQL template and inject the validated source table.

    BigQuery table identifiers cannot be provided as normal query
    parameters, so the table identifier is inserted after identifier
    validation.
    """

    query = sql_file.read_text(
        encoding="utf-8"
    )

    placeholder = "{{SOURCE_TABLE}}"

    if placeholder not in query:
        raise RuntimeError(
            f"The SQL file must contain {placeholder}."
        )

    query = query.replace(
        placeholder,
        source_table_id,
    )

    if "{{" in query or "}}" in query:
        raise RuntimeError(
            "The SQL file contains unresolved template "
            "placeholders."
        )

    return query


def build_query_parameters(
    config: TrainingDatasetConfig,
) -> list[bigquery.ScalarQueryParameter]:
    """
    Build parameterized values passed safely to BigQuery.
    """

    return [
        bigquery.ScalarQueryParameter(
            "training_start_date",
            "DATE",
            config.training_start_date,
        ),
        bigquery.ScalarQueryParameter(
            "training_end_date",
            "DATE",
            config.training_end_date,
        ),
        bigquery.ScalarQueryParameter(
            "validation_days",
            "INT64",
            config.validation_days,
        ),
        bigquery.ScalarQueryParameter(
            "test_days",
            "INT64",
            config.test_days,
        ),
        bigquery.ScalarQueryParameter(
            "minimum_previous_orders",
            "INT64",
            config.minimum_previous_orders,
        ),
        bigquery.ScalarQueryParameter(
            "feature_schema_version",
            "STRING",
            config.feature_schema_version,
        ),
    ]


def execute_training_dataset_query(
    client: bigquery.Client,
    config: TrainingDatasetConfig,
) -> bigquery.QueryJob:
    """
    Execute the SQL file and write results to the output table.
    """

    query = load_training_query(
        sql_file=config.sql_file,
        source_table_id=config.source_table_id,
    )

    write_disposition = (
        bigquery.WriteDisposition.WRITE_TRUNCATE
        if config.replace_existing
        else bigquery.WriteDisposition.WRITE_EMPTY
    )

    job_config = bigquery.QueryJobConfig(
        destination=config.output_table_id,
        write_disposition=write_disposition,
        query_parameters=build_query_parameters(config),
        use_legacy_sql=False,
        labels={
            "application": "fraud-detection",
            "job-type": "training-dataset",
        },
    )

    query_job = client.query(
        query=query,
        job_config=job_config,
        location=config.location,
    )

    query_job.result()

    return query_job


def configure_output_table(
    client: bigquery.Client,
    output_table_id: str,
) -> None:
    """
    Add metadata and clustering to the output table.
    """

    table = client.get_table(output_table_id)

    table.description = (
        "Time-based fraud model training dataset containing "
        "engineered order features and fraud labels."
    )

    table.clustering_fields = [
        "dataset_split",
        "is_fraud",
    ]

    client.update_table(
        table,
        fields=[
            "description",
            "clustering_fields",
        ],
    )


def collect_dataset_statistics(
    client: bigquery.Client,
    config: TrainingDatasetConfig,
) -> dict[str, Any]:
    """
    Collect counts and fraud rates for each dataset split.
    """

    statistics_query = f"""
    SELECT
        dataset_split,
        COUNT(*) AS row_count,
        COUNTIF(is_fraud = 1) AS fraud_count,
        COUNTIF(is_fraud = 0) AS legitimate_count,

        SAFE_DIVIDE(
            COUNTIF(is_fraud = 1),
            COUNT(*)
        ) AS fraud_rate,

        MIN(order_timestamp) AS minimum_timestamp,
        MAX(order_timestamp) AS maximum_timestamp

    FROM `{config.output_table_id}`

    GROUP BY dataset_split

    ORDER BY
        CASE dataset_split
            WHEN 'TRAIN' THEN 1
            WHEN 'VALIDATION' THEN 2
            WHEN 'TEST' THEN 3
            ELSE 4
        END
    """

    rows = client.query(
        statistics_query,
        location=config.location,
    ).result()

    splits: dict[str, Any] = {}
    total_rows = 0
    total_fraud = 0

    for row in rows:
        split_name = row["dataset_split"]

        split_statistics = {
            "row_count": row["row_count"],
            "fraud_count": row["fraud_count"],
            "legitimate_count": (
                row["legitimate_count"]
            ),
            "fraud_rate": float(
                row["fraud_rate"] or 0
            ),
            "minimum_timestamp": (
                row["minimum_timestamp"].isoformat()
                if row["minimum_timestamp"]
                else None
            ),
            "maximum_timestamp": (
                row["maximum_timestamp"].isoformat()
                if row["maximum_timestamp"]
                else None
            ),
        }

        splits[split_name] = split_statistics

        total_rows += row["row_count"]
        total_fraud += row["fraud_count"]

    return {
        "output_table": config.output_table_id,
        "total_rows": total_rows,
        "total_fraud": total_fraud,
        "overall_fraud_rate": (
            total_fraud / total_rows
            if total_rows
            else 0.0
        ),
        "splits": splits,
    }


def validate_dataset_statistics(
    statistics: dict[str, Any],
) -> None:
    """
    Confirm that all splits contain both target classes.
    """

    if statistics["total_rows"] == 0:
        raise RuntimeError(
            "The generated training dataset contains no rows."
        )

    required_splits = {
        "TRAIN",
        "VALIDATION",
        "TEST",
    }

    available_splits = set(
        statistics["splits"]
    )

    missing_splits = (
        required_splits - available_splits
    )

    if missing_splits:
        raise RuntimeError(
            "The dataset is missing required splits: "
            f"{sorted(missing_splits)}"
        )

    for split_name in required_splits:
        split = statistics["splits"][split_name]

        if split["row_count"] == 0:
            raise RuntimeError(
                f"{split_name} contains no rows."
            )

        if split["fraud_count"] == 0:
            raise RuntimeError(
                f"{split_name} contains no fraud examples."
            )

        if split["legitimate_count"] == 0:
            raise RuntimeError(
                f"{split_name} contains no legitimate examples."
            )


def build_training_dataset(
    config: TrainingDatasetConfig,
) -> dict[str, Any]:
    """
    Build and validate the BigQuery training dataset.
    """

    validate_config(config)

    client = bigquery.Client(
        project=config.project_id,
        location=config.location,
    )

    ensure_dataset_exists(
        client,
        project_id=config.project_id,
        dataset_name=config.output_dataset,
        location=config.location,
    )

    check_source_table_exists(
        client,
        config.source_table_id,
    )

    validate_source_columns(
        client,
        config.source_table_id,
    )

    print(
        {
            "action": "build_training_dataset",
            "sql_file": str(config.sql_file),
            "source_table": config.source_table_id,
            "output_table": config.output_table_id,
            "training_start_date": (
                config.training_start_date
            ),
            "training_end_date": (
                config.training_end_date
            ),
            "validation_days": config.validation_days,
            "test_days": config.test_days,
            "replace_existing": (
                config.replace_existing
            ),
        }
    )

    query_job = execute_training_dataset_query(
        client,
        config,
    )

    configure_output_table(
        client,
        config.output_table_id,
    )

    statistics = collect_dataset_statistics(
        client,
        config,
    )

    validate_dataset_statistics(statistics)

    result = {
        "status": "completed",
        "query_job_id": query_job.job_id,
        **statistics,
    }

    print(result)

    return result


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build the fraud model training dataset "
            "in BigQuery."
        )
    )

    parser.add_argument(
        "--project-id",
        required=True,
    )

    parser.add_argument(
        "--source-dataset",
        required=True,
    )

    parser.add_argument(
        "--output-dataset",
        required=True,
    )

    parser.add_argument(
        "--source-table",
        default=DEFAULT_SOURCE_TABLE,
    )

    parser.add_argument(
        "--output-table",
        default=DEFAULT_OUTPUT_TABLE,
    )

    parser.add_argument(
        "--location",
        default=DEFAULT_LOCATION,
    )

    parser.add_argument(
        "--training-start-date",
        required=True,
    )

    parser.add_argument(
        "--training-end-date",
        required=True,
    )

    parser.add_argument(
        "--validation-days",
        type=int,
        default=30,
    )

    parser.add_argument(
        "--test-days",
        type=int,
        default=30,
    )

    parser.add_argument(
        "--feature-schema-version",
        default=DEFAULT_FEATURE_SCHEMA_VERSION,
    )

    parser.add_argument(
        "--minimum-previous-orders",
        type=int,
        default=0,
    )

    parser.add_argument(
        "--sql-file",
        type=Path,
        default=DEFAULT_SQL_FILE,
        help=(
            "Path to the SQL template. Default: "
            f"{DEFAULT_SQL_FILE}"
        ),
    )

    parser.add_argument(
        "--replace-existing",
        action=argparse.BooleanOptionalAction,
        default=True,
    )

    return parser.parse_args()


def main() -> None:
    args = parse_arguments()

    config = TrainingDatasetConfig(
        project_id=args.project_id,
        source_dataset=args.source_dataset,
        output_dataset=args.output_dataset,
        source_table=args.source_table,
        output_table=args.output_table,
        location=args.location,
        training_start_date=args.training_start_date,
        training_end_date=args.training_end_date,
        validation_days=args.validation_days,
        test_days=args.test_days,
        feature_schema_version=(
            args.feature_schema_version
        ),
        minimum_previous_orders=(
            args.minimum_previous_orders
        ),
        replace_existing=args.replace_existing,
        sql_file=args.sql_file.resolve(),
    )

    build_training_dataset(config)


if __name__ == "__main__":
    main()
