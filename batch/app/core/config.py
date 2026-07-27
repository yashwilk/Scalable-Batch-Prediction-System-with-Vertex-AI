"""Core configuration for batch prediction service."""

from dataclasses import dataclass


@dataclass
class Settings:
    """Application settings."""
    project_id: str = "YOUR_PROJECT_ID"
    vertex_ai_endpoint: str = "us-central1-aiplatform.googleapis.com"
    pipeline_yaml_path: str = "pipeline/compiled/batch_prediction_pipeline.yaml"


settings = Settings()
