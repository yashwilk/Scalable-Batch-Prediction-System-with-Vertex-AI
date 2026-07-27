from __future__ import annotations

import argparse
import io
import json
import logging
import os
import re
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
import sklearn
from google.cloud import bigquery, storage
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    log_loss,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler


LOGGER = logging.getLogger(__name__)

DEFAULT_LOCATION = "europe-west2"
DEFAULT_TRAINING_TABLE = "fraud_training_dataset"
DEFAULT_MODEL_DIR = "build/model"
DEFAULT_MODEL_VERSION = "v1"
DEFAULT_FEATURE_SCHEMA_VERSION = "v1"
DEFAULT_RANDOM_STATE = 42


NUMERICAL_FEATURES = [
    "amount",
    "account_age_days",
    "previous_orders",
    "previous_declines",
    "decline_rate",
    "country_mismatch",
]

CATEGORICAL_FEATURES = [
    "device_type",
    "payment_method",
]

MODEL_FEATURES = (
    NUMERICAL_FEATURES
    + CATEGORICAL_FEATURES
)

TARGET_COLUMN = "is_fraud"

NON_MODEL_COLUMNS = [
    "order_id",
    "customer_id",
    "order_timestamp",
    "dataset_split",
    "feature_schema_version",
    "dataset_created_at",
]


@dataclass(frozen=True)
class TrainingConfig:
    project_id: str
    dataset_name: str
    table_name: str
    location: str
    model_dir: str
    model_version: str
    feature_schema_version: str

    max_iterations: int
    regularization_strength: float
    class_weight: str | None
    random_state: int

    review_threshold: float
    reject_threshold: float

    maximum_training_rows: int | None
    maximum_validation_rows: int | None

    @property
    def training_table_id(self) -> str:
        return (
            f"{self.project_id}."
            f"{self.dataset_name}."
            f"{self.table_name}"
        )


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | %(levelname)s | "
            "%(name)s | %(message)s"
        ),
    )


def validate_identifier(
    value: str,
    field_name: str,
) -> None:
    pattern = re.compile(r"^[A-Za-z0-9_-]+$")

    if not pattern.fullmatch(value):
        raise ValueError(
            f"{field_name} contains unsupported characters: "
            f"{value}"
        )


def validate_gcs_uri(uri: str) -> None:
    if not uri.startswith("gs://"):
        raise ValueError(
            f"Expected a GCS URI beginning with gs://: {uri}"
        )

    path = uri.removeprefix("gs://")

    if not path or "/" not in path:
        raise ValueError(
            "GCS model directory must include a bucket and "
            "directory, for example "
            "gs://my-bucket/models/fraud/v1."
        )


def validate_config(config: TrainingConfig) -> None:
    validate_identifier(
        config.project_id,
        "project_id",
    )
    validate_identifier(
        config.dataset_name,
        "dataset_name",
    )
    validate_identifier(
        config.table_name,
        "table_name",
    )

    if not config.model_dir:
        raise ValueError(
            "model_dir cannot be empty."
        )

    if config.model_dir.startswith("gs://"):
        validate_gcs_uri(config.model_dir)

    if config.max_iterations < 1:
        raise ValueError(
            "max_iterations must be at least 1."
        )

    if config.regularization_strength <= 0:
        raise ValueError(
            "regularization_strength must be greater than 0."
        )

    if not 0 <= config.review_threshold <= 1:
        raise ValueError(
            "review_threshold must be between 0 and 1."
        )

    if not 0 <= config.reject_threshold <= 1:
        raise ValueError(
            "reject_threshold must be between 0 and 1."
        )

    if (
        config.review_threshold
        >= config.reject_threshold
    ):
        raise ValueError(
            "review_threshold must be lower than "
            "reject_threshold."
        )

    for field_name, value in [
        (
            "maximum_training_rows",
            config.maximum_training_rows,
        ),
        (
            "maximum_validation_rows",
            config.maximum_validation_rows,
        ),
    ]:
        if value is not None and value < 1:
            raise ValueError(
                f"{field_name} must be at least 1."
            )


def verify_training_table(
    client: bigquery.Client,
    config: TrainingConfig,
) -> None:
    try:
        table = client.get_table(
            config.training_table_id
        )
    except Exception as exc:
        raise RuntimeError(
            "Training table does not exist or cannot be "
            f"accessed: {config.training_table_id}"
        ) from exc

    required_columns = set(
        MODEL_FEATURES
        + [
            TARGET_COLUMN,
            "dataset_split",
            "feature_schema_version",
        ]
    )

    available_columns = {
        field.name
        for field in table.schema
    }

    missing_columns = (
        required_columns - available_columns
    )

    if missing_columns:
        raise RuntimeError(
            "Training table is missing required columns: "
            f"{sorted(missing_columns)}"
        )


def build_split_query(
    config: TrainingConfig,
    split_name: str,
    maximum_rows: int | None,
) -> tuple[
    str,
    list[bigquery.ScalarQueryParameter],
]:
    if split_name not in {
        "TRAIN",
        "VALIDATION",
        "TEST",
    }:
        raise ValueError(
            f"Unsupported dataset split: {split_name}"
        )

    selected_columns = ",\n        ".join(
        [
            *MODEL_FEATURES,
            TARGET_COLUMN,
        ]
    )

    limit_clause = ""

    parameters = [
        bigquery.ScalarQueryParameter(
            "dataset_split",
            "STRING",
            split_name,
        ),
        bigquery.ScalarQueryParameter(
            "feature_schema_version",
            "STRING",
            config.feature_schema_version,
        ),
    ]

    if maximum_rows is not None:
        limit_clause = "\nLIMIT @maximum_rows"

        parameters.append(
            bigquery.ScalarQueryParameter(
                "maximum_rows",
                "INT64",
                maximum_rows,
            )
        )

    query = f"""
    SELECT
        {selected_columns}

    FROM `{config.training_table_id}`

    WHERE dataset_split = @dataset_split
      AND feature_schema_version
          = @feature_schema_version

    ORDER BY
        FARM_FINGERPRINT(
            CONCAT(
                CAST(amount AS STRING),
                '|',
                CAST(account_age_days AS STRING),
                '|',
                CAST(previous_orders AS STRING)
            )
        )
    {limit_clause}
    """

    return query, parameters


def load_dataset_split(
    client: bigquery.Client,
    config: TrainingConfig,
    *,
    split_name: str,
    maximum_rows: int | None,
) -> pd.DataFrame:
    query, parameters = build_split_query(
        config=config,
        split_name=split_name,
        maximum_rows=maximum_rows,
    )

    LOGGER.info(
        "Loading %s rows from %s",
        split_name,
        config.training_table_id,
    )

    query_job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            query_parameters=parameters,
            use_legacy_sql=False,
            labels={
                "application": "fraud-detection",
                "job-type": "model-training",
                "dataset-split": split_name.lower(),
            },
        ),
        location=config.location,
    )

    dataframe = query_job.to_dataframe(
        create_bqstorage_client=True,
    )

    if dataframe.empty:
        raise RuntimeError(
            f"{split_name} contains no rows."
        )

    LOGGER.info(
        "%s rows loaded: %d",
        split_name,
        len(dataframe),
    )

    return dataframe


def validate_dataframe(
    dataframe: pd.DataFrame,
    split_name: str,
) -> None:
    required_columns = set(
        MODEL_FEATURES + [TARGET_COLUMN]
    )

    missing_columns = (
        required_columns
        - set(dataframe.columns)
    )

    if missing_columns:
        raise RuntimeError(
            f"{split_name} is missing columns: "
            f"{sorted(missing_columns)}"
        )

    if dataframe[TARGET_COLUMN].isna().any():
        raise RuntimeError(
            f"{split_name} contains null targets."
        )

    target_values = set(
        dataframe[TARGET_COLUMN]
        .astype(int)
        .unique()
        .tolist()
    )

    if not target_values.issubset({0, 1}):
        raise RuntimeError(
            f"{split_name} has invalid targets: "
            f"{sorted(target_values)}"
        )

    if target_values != {0, 1}:
        raise RuntimeError(
            f"{split_name} must contain both fraud and "
            "legitimate examples."
        )


def split_features_and_target(
    dataframe: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.Series]:
    features = dataframe[
        MODEL_FEATURES
    ].copy()

    target = (
        dataframe[TARGET_COLUMN]
        .astype("int64")
        .copy()
    )

    for column in NUMERICAL_FEATURES:
        features[column] = pd.to_numeric(
            features[column],
            errors="coerce",
        )

    for column in CATEGORICAL_FEATURES:
        features[column] = (
            features[column]
            .astype("string")
            .fillna("unknown")
        )

    return features, target


def build_model(
    config: TrainingConfig,
) -> Pipeline:
    numerical_pipeline = Pipeline(
        steps=[
            (
                "imputer",
                SimpleImputer(
                    strategy="median",
                    add_indicator=True,
                ),
            ),
            (
                "scaler",
                StandardScaler(),
            ),
        ]
    )

    categorical_pipeline = Pipeline(
        steps=[
            (
                "imputer",
                SimpleImputer(
                    strategy="most_frequent",
                ),
            ),
            (
                "one_hot_encoder",
                OneHotEncoder(
                    handle_unknown="ignore",
                    min_frequency=2,
                ),
            ),
        ]
    )

    preprocessor = ColumnTransformer(
        transformers=[
            (
                "numerical",
                numerical_pipeline,
                NUMERICAL_FEATURES,
            ),
            (
                "categorical",
                categorical_pipeline,
                CATEGORICAL_FEATURES,
            ),
        ],
        remainder="drop",
    )

    classifier = LogisticRegression(
        C=config.regularization_strength,
        max_iter=config.max_iterations,
        class_weight=config.class_weight,
        random_state=config.random_state,
        solver="liblinear",
    )

    return Pipeline(
        steps=[
            (
                "preprocessor",
                preprocessor,
            ),
            (
                "classifier",
                classifier,
            ),
        ]
    )


def find_best_f1_threshold(
    targets: pd.Series,
    probabilities: np.ndarray,
) -> float:
    precision, recall, thresholds = (
        precision_recall_curve(
            targets,
            probabilities,
        )
    )

    if len(thresholds) == 0:
        return 0.5

    denominator = precision[:-1] + recall[:-1]

    f1_scores = np.divide(
        2 * precision[:-1] * recall[:-1],
        denominator,
        out=np.zeros_like(
            denominator,
            dtype=float,
        ),
        where=denominator != 0,
    )

    best_index = int(
        np.nanargmax(f1_scores)
    )

    return float(thresholds[best_index])


def calculate_threshold_metrics(
    targets: pd.Series,
    probabilities: np.ndarray,
    threshold: float,
) -> dict[str, Any]:
    predictions = (
        probabilities >= threshold
    ).astype(int)

    tn, fp, fn, tp = confusion_matrix(
        targets,
        predictions,
        labels=[0, 1],
    ).ravel()

    return {
        "threshold": threshold,
        "precision": float(
            precision_score(
                targets,
                predictions,
                zero_division=0,
            )
        ),
        "recall": float(
            recall_score(
                targets,
                predictions,
                zero_division=0,
            )
        ),
        "f1": float(
            f1_score(
                targets,
                predictions,
                zero_division=0,
            )
        ),
        "true_negatives": int(tn),
        "false_positives": int(fp),
        "false_negatives": int(fn),
        "true_positives": int(tp),
        "predicted_positive_count": int(
            predictions.sum()
        ),
        "predicted_positive_rate": float(
            predictions.mean()
        ),
    }


def calculate_validation_metrics(
    targets: pd.Series,
    probabilities: np.ndarray,
    config: TrainingConfig,
) -> dict[str, Any]:
    best_f1_threshold = find_best_f1_threshold(
        targets,
        probabilities,
    )

    return {
        "row_count": int(len(targets)),
        "fraud_count": int(targets.sum()),
        "legitimate_count": int(
            len(targets) - targets.sum()
        ),
        "fraud_rate": float(
            targets.mean()
        ),
        "roc_auc": float(
            roc_auc_score(
                targets,
                probabilities,
            )
        ),
        "average_precision": float(
            average_precision_score(
                targets,
                probabilities,
            )
        ),
        "log_loss": float(
            log_loss(
                targets,
                probabilities,
                labels=[0, 1],
            )
        ),
        "best_f1_threshold": (
            best_f1_threshold
        ),
        "best_f1_threshold_metrics": (
            calculate_threshold_metrics(
                targets,
                probabilities,
                best_f1_threshold,
            )
        ),
        "review_threshold_metrics": (
            calculate_threshold_metrics(
                targets,
                probabilities,
                config.review_threshold,
            )
        ),
        "reject_threshold_metrics": (
            calculate_threshold_metrics(
                targets,
                probabilities,
                config.reject_threshold,
            )
        ),
    }


def calculate_training_statistics(
    targets: pd.Series,
) -> dict[str, Any]:
    fraud_count = int(targets.sum())
    row_count = int(len(targets))

    return {
        "row_count": row_count,
        "fraud_count": fraud_count,
        "legitimate_count": (
            row_count - fraud_count
        ),
        "fraud_rate": float(
            fraud_count / row_count
        ),
    }


def serialize_joblib(
    value: Any,
) -> bytes:
    buffer = io.BytesIO()
    joblib.dump(value, buffer)
    return buffer.getvalue()


def serialize_json(
    value: dict[str, Any],
) -> bytes:
    return json.dumps(
        value,
        indent=2,
        sort_keys=True,
        default=str,
    ).encode("utf-8")


def parse_gcs_uri(
    uri: str,
) -> tuple[str, str]:
    validate_gcs_uri(uri)

    path = uri.removeprefix("gs://")
    bucket_name, object_prefix = path.split(
        "/",
        maxsplit=1,
    )

    return (
        bucket_name,
        object_prefix.rstrip("/"),
    )


def save_bytes_to_gcs(
    storage_client: storage.Client,
    *,
    destination_uri: str,
    contents: bytes,
    content_type: str,
) -> str:
    bucket_name, object_name = parse_gcs_uri(
        destination_uri
    )

    bucket = storage_client.bucket(
        bucket_name
    )

    blob = bucket.blob(object_name)

    blob.upload_from_string(
        contents,
        content_type=content_type,
    )

    return destination_uri


def save_artifacts_to_gcs(
    storage_client: storage.Client,
    *,
    model_dir: str,
    model: Pipeline,
    metrics: dict[str, Any],
    metadata: dict[str, Any],
    schema: dict[str, Any],
) -> dict[str, str]:
    model_dir = model_dir.rstrip("/")

    artifact_contents = {
        "model.joblib": (
            serialize_joblib(model),
            "application/octet-stream",
        ),
        "metrics.json": (
            serialize_json(metrics),
            "application/json",
        ),
        "metadata.json": (
            serialize_json(metadata),
            "application/json",
        ),
        "schema.json": (
            serialize_json(schema),
            "application/json",
        ),
    }

    artifact_uris: dict[str, str] = {}

    for filename, (
        contents,
        content_type,
    ) in artifact_contents.items():
        destination_uri = (
            f"{model_dir}/{filename}"
        )

        save_bytes_to_gcs(
            storage_client,
            destination_uri=destination_uri,
            contents=contents,
            content_type=content_type,
        )

        artifact_uris[filename] = (
            destination_uri
        )

    return artifact_uris


def save_artifacts_locally(
    *,
    model_dir: str,
    model: Pipeline,
    metrics: dict[str, Any],
    metadata: dict[str, Any],
    schema: dict[str, Any],
) -> dict[str, str]:
    output_directory = Path(
        model_dir
    ).resolve()

    output_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    artifact_paths = {
        "model.joblib": (
            output_directory
            / "model.joblib"
        ),
        "metrics.json": (
            output_directory
            / "metrics.json"
        ),
        "metadata.json": (
            output_directory
            / "metadata.json"
        ),
        "schema.json": (
            output_directory
            / "schema.json"
        ),
    }

    joblib.dump(
        model,
        artifact_paths["model.joblib"],
    )

    artifact_paths["metrics.json"].write_text(
        json.dumps(
            metrics,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    artifact_paths["metadata.json"].write_text(
        json.dumps(
            metadata,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    artifact_paths["schema.json"].write_text(
        json.dumps(
            schema,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    return {
        filename: str(path)
        for filename, path
        in artifact_paths.items()
    }


def save_training_artifacts(
    *,
    config: TrainingConfig,
    model: Pipeline,
    metrics: dict[str, Any],
    metadata: dict[str, Any],
    schema: dict[str, Any],
) -> dict[str, str]:
    if config.model_dir.startswith("gs://"):
        storage_client = storage.Client(
            project=config.project_id
        )

        return save_artifacts_to_gcs(
            storage_client,
            model_dir=config.model_dir,
            model=model,
            metrics=metrics,
            metadata=metadata,
            schema=schema,
        )

    return save_artifacts_locally(
        model_dir=config.model_dir,
        model=model,
        metrics=metrics,
        metadata=metadata,
        schema=schema,
    )


def train_model(
    config: TrainingConfig,
) -> dict[str, Any]:
    validate_config(config)

    bigquery_client = bigquery.Client(
        project=config.project_id,
        location=config.location,
    )

    verify_training_table(
        bigquery_client,
        config,
    )

    training_dataframe = load_dataset_split(
        bigquery_client,
        config,
        split_name="TRAIN",
        maximum_rows=(
            config.maximum_training_rows
        ),
    )

    validation_dataframe = load_dataset_split(
        bigquery_client,
        config,
        split_name="VALIDATION",
        maximum_rows=(
            config.maximum_validation_rows
        ),
    )

    validate_dataframe(
        training_dataframe,
        "TRAIN",
    )

    validate_dataframe(
        validation_dataframe,
        "VALIDATION",
    )

    training_features, training_targets = (
        split_features_and_target(
            training_dataframe
        )
    )

    validation_features, validation_targets = (
        split_features_and_target(
            validation_dataframe
        )
    )

    model = build_model(config)

    LOGGER.info(
        "Training model using %d rows",
        len(training_features),
    )

    model.fit(
        training_features,
        training_targets,
    )

    validation_probabilities = (
        model.predict_proba(
            validation_features
        )[:, 1]
    )

    validation_metrics = (
        calculate_validation_metrics(
            validation_targets,
            validation_probabilities,
            config,
        )
    )

    training_statistics = (
        calculate_training_statistics(
            training_targets
        )
    )

    training_timestamp = (
        datetime.now(timezone.utc)
        .isoformat()
    )

    metrics = {
        "training": training_statistics,
        "validation": validation_metrics,
    }

    metadata = {
        "model_name": (
            "fraud-logistic-regression"
        ),
        "model_version": (
            config.model_version
        ),
        "model_type": (
            "sklearn.linear_model."
            "LogisticRegression"
        ),
        "training_timestamp": (
            training_timestamp
        ),
        "training_table": (
            config.training_table_id
        ),
        "feature_schema_version": (
            config.feature_schema_version
        ),
        "features": MODEL_FEATURES,
        "target": TARGET_COLUMN,
        "review_threshold": (
            config.review_threshold
        ),
        "reject_threshold": (
            config.reject_threshold
        ),
        "training_parameters": {
            "max_iterations": (
                config.max_iterations
            ),
            "regularization_strength": (
                config.regularization_strength
            ),
            "class_weight": (
                config.class_weight
            ),
            "random_state": (
                config.random_state
            ),
        },
        "library_versions": {
            "python": (
                os.sys.version.split()[0]
            ),
            "scikit_learn": (
                sklearn.__version__
            ),
            "pandas": pd.__version__,
            "numpy": np.__version__,
        },
    }

    schema = {
        "feature_schema_version": (
            config.feature_schema_version
        ),
        "numerical_features": (
            NUMERICAL_FEATURES
        ),
        "categorical_features": (
            CATEGORICAL_FEATURES
        ),
        "model_features": MODEL_FEATURES,
        "target_column": TARGET_COLUMN,
        "excluded_columns": (
            NON_MODEL_COLUMNS
        ),
        "expected_prediction_output": {
            "fraud_probability": "FLOAT64",
        },
    }

    artifact_locations = (
        save_training_artifacts(
            config=config,
            model=model,
            metrics=metrics,
            metadata=metadata,
            schema=schema,
        )
    )

    result = {
        "status": "completed",
        "model_dir": config.model_dir,
        "model_version": (
            config.model_version
        ),
        "training_table": (
            config.training_table_id
        ),
        "training_statistics": (
            training_statistics
        ),
        "validation_metrics": (
            validation_metrics
        ),
        "artifacts": artifact_locations,
    }

    LOGGER.info(
        "Training completed: %s",
        json.dumps(
            result,
            indent=2,
            default=str,
        ),
    )

    return result


def resolve_model_dir(
    explicit_model_dir: str | None,
) -> str:
    if explicit_model_dir:
        return explicit_model_dir

    vertex_model_dir = os.getenv(
        "AIP_MODEL_DIR"
    )

    if vertex_model_dir:
        return vertex_model_dir

    return DEFAULT_MODEL_DIR


def parse_class_weight(
    value: str,
) -> str | None:
    normalized_value = (
        value.strip().lower()
    )

    if normalized_value == "none":
        return None

    if normalized_value == "balanced":
        return "balanced"

    raise argparse.ArgumentTypeError(
        "class-weight must be 'balanced' or 'none'."
    )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Train the fraud classification model from "
            "a BigQuery training dataset."
        )
    )

    parser.add_argument(
        "--project-id",
        required=True,
    )

    parser.add_argument(
        "--dataset-name",
        required=True,
        help=(
            "BigQuery dataset containing the training table."
        ),
    )

    parser.add_argument(
        "--table-name",
        default=DEFAULT_TRAINING_TABLE,
    )

    parser.add_argument(
        "--location",
        default=DEFAULT_LOCATION,
    )

    parser.add_argument(
        "--model-dir",
        default=None,
        help=(
            "Local directory or GCS URI. When omitted, "
            "AIP_MODEL_DIR is used on Vertex AI."
        ),
    )

    parser.add_argument(
        "--model-version",
        default=DEFAULT_MODEL_VERSION,
    )

    parser.add_argument(
        "--feature-schema-version",
        default=DEFAULT_FEATURE_SCHEMA_VERSION,
    )

    parser.add_argument(
        "--max-iterations",
        type=int,
        default=1000,
    )

    parser.add_argument(
        "--regularization-strength",
        type=float,
        default=1.0,
        help=(
            "Logistic regression C value. Smaller values "
            "apply stronger regularization."
        ),
    )

    parser.add_argument(
        "--class-weight",
        type=parse_class_weight,
        default="balanced",
        help="Use 'balanced' or 'none'.",
    )

    parser.add_argument(
        "--random-state",
        type=int,
        default=DEFAULT_RANDOM_STATE,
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
        "--maximum-training-rows",
        type=int,
        default=None,
        help=(
            "Optional row limit for development or testing."
        ),
    )

    parser.add_argument(
        "--maximum-validation-rows",
        type=int,
        default=None,
        help=(
            "Optional validation row limit for development."
        ),
    )

    return parser.parse_args()


def main() -> None:
    configure_logging()

    args = parse_arguments()

    config = TrainingConfig(
        project_id=args.project_id,
        dataset_name=args.dataset_name,
        table_name=args.table_name,
        location=args.location,
        model_dir=resolve_model_dir(
            args.model_dir
        ),
        model_version=args.model_version,
        feature_schema_version=(
            args.feature_schema_version
        ),
        max_iterations=args.max_iterations,
        regularization_strength=(
            args.regularization_strength
        ),
        class_weight=args.class_weight,
        random_state=args.random_state,
        review_threshold=(
            args.review_threshold
        ),
        reject_threshold=(
            args.reject_threshold
        ),
        maximum_training_rows=(
            args.maximum_training_rows
        ),
        maximum_validation_rows=(
            args.maximum_validation_rows
        ),
    )

    train_model(config)


if __name__ == "__main__":
    main()
