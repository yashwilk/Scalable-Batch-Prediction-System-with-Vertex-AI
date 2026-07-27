"""Training pipeline definition."""

from kfp import dsl


@dsl.pipeline(
    name="training-pipeline",
    description="Model training, evaluation, and registration pipeline"
)
def training_pipeline():
    """Defines the training pipeline DAG."""
    pass
