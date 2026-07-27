"""Write pipeline run metadata component."""

from kfp import dsl


@dsl.component
def write_pipeline_run():
    """Writes pipeline execution metadata to BigQuery."""
    pass
