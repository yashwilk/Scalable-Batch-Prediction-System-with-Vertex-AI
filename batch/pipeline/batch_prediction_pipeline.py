"""Batch prediction pipeline definition."""

from kfp import dsl


@dsl.pipeline(
    name="batch-prediction-pipeline",
    description="Daily batch fraud prediction pipeline"
)
def batch_prediction_pipeline():
    """Defines the batch prediction pipeline DAG."""
    pass
