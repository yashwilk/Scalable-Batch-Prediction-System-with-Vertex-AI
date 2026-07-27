from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path

import joblib
import pandas as pd
from google.cloud import bigquery, storage
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from xgboost import XGBClassifier


NUMERIC_FEATURES = [
    "amount",
    "account_age_days",
    "previous_orders",
    "previous_declines",
    "decline_rate",
    "country_mismatch",
]

CATEGORICAL_FEATURES = [
    "currency",
    "payment_method",
]


def build_training_query(project_id: str) -> str:
    return f"""
    SELECT
        CAST(amount AS FLOAT64) AS amount,
        currency,
        payment_method,

        GREATEST(
            TIMESTAMP_DIFF(
                order_timestamp,
                account_created_at,
                DAY
            ),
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

        CAST(
            billing_country != shipping_country
            AS INT64
        ) AS country_mismatch,

        is_fraud
    FROM `{project_id}.commerce.orders`
    WHERE is_fraud IS NOT NULL
    """


def upload_directory(
    local_directory: Path,
    bucket_name: str,
    destination_prefix: str,
) -> None:
    client = storage.Client()
    bucket = client.bucket(bucket_name)

    for local_file in local_directory.rglob("*"):
        if not local_file.is_file():
            continue

        relative_path = local_file.relative_to(local_directory)
        destination = f"{destination_prefix}/{relative_path}".strip("/")

        blob = bucket.blob(destination)
        blob.upload_from_filename(str(local_file))

        print(f"Uploaded gs://{bucket_name}/{destination}")


def train(
    project_id: str,
    model_bucket: str,
    model_prefix: str,
) -> None:
    client = bigquery.Client(project=project_id)

    dataframe = client.query(
        build_training_query(project_id)
    ).to_dataframe()

    if dataframe.empty:
        raise ValueError("Training query returned no rows.")

    if dataframe["is_fraud"].nunique() < 2:
        raise ValueError(
            "Training data must contain both fraud and non-fraud labels."
        )

    x = dataframe[NUMERIC_FEATURES + CATEGORICAL_FEATURES]
    y = dataframe["is_fraud"].astype(int)

    x_train, x_test, y_train, y_test = train_test_split(
        x,
        y,
        test_size=0.2,
        random_state=42,
        stratify=y,
    )

    numeric_pipeline = Pipeline(
        steps=[
            (
                "imputer",
                SimpleImputer(strategy="median"),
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
                SimpleImputer(strategy="most_frequent"),
            ),
            (
                "encoder",
                OneHotEncoder(
                    handle_unknown="ignore",
                    sparse_output=True,
                ),
            ),
        ]
    )

    preprocessing = ColumnTransformer(
        transformers=[
            (
                "numeric",
                numeric_pipeline,
                NUMERIC_FEATURES,
            ),
            (
                "categorical",
                categorical_pipeline,
                CATEGORICAL_FEATURES,
            ),
        ]
    )

    classifier = XGBClassifier(
        n_estimators=300,
        max_depth=5,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        objective="binary:logistic",
        eval_metric="logloss",
        random_state=42,
    )

    model = Pipeline(
        steps=[
            ("preprocessing", preprocessing),
            ("classifier", classifier),
        ]
    )

    model.fit(x_train, y_train)

    probabilities = model.predict_proba(x_test)[:, 1]
    predictions = model.predict(x_test)

    auc = roc_auc_score(y_test, probabilities)

    print(f"Validation ROC-AUC: {auc:.4f}")
    print(classification_report(y_test, predictions))

    bucket_name = model_bucket.removeprefix("gs://").split("/")[0]

    with tempfile.TemporaryDirectory() as temporary_directory:
        artifact_directory = Path(temporary_directory)

        model_path = artifact_directory / "model.joblib"
        metadata_path = artifact_directory / "metadata.json"

        joblib.dump(model, model_path)

        metadata = {
            "numeric_features": NUMERIC_FEATURES,
            "categorical_features": CATEGORICAL_FEATURES,
            "validation_roc_auc": auc,
        }

        metadata_path.write_text(
            json.dumps(metadata, indent=2),
            encoding="utf-8",
        )

        upload_directory(
            local_directory=artifact_directory,
            bucket_name=bucket_name,
            destination_prefix=model_prefix,
        )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--project-id",
        required=True,
    )

    parser.add_argument(
        "--model-bucket",
        required=True,
    )

    parser.add_argument(
        "--model-prefix",
        default="fraud-model/v1",
    )

    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_arguments()

    train(
        project_id=arguments.project_id,
        model_bucket=arguments.model_bucket,
        model_prefix=arguments.model_prefix,
    )
