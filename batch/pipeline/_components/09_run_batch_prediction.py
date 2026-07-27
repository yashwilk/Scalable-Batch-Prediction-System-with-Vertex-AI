"""Run batch prediction component."""

from kfp import dsl


@dsl.component
def run_batch_prediction():
    """Runs batch predictions using the registered model."""
    pass
