"""Publish alerts component."""

from kfp import dsl


@dsl.component
def publish_alerts():
    """Publishes fraud alerts to Pub/Sub."""
    pass
