-- Prediction tables.
--
-- NOTE: the raw Vertex AI output table is NOT created here.
-- Vertex AI Batch Prediction generates its own output table.
-- The normalisation component reads that generated table and
-- writes the cleaned, typed rows into normalized_predictions
-- below (with model + schema lineage).

CREATE TABLE IF NOT EXISTS
  `PROJECT_ID.OUTPUT_DATASET.normalized_predictions`
(
  pipeline_run_id STRING NOT NULL,
  batch_date DATE NOT NULL,

  order_id STRING NOT NULL,

  fraud_probability FLOAT64 NOT NULL,
  predicted_class INT64,

  model_resource_name STRING NOT NULL,
  model_version STRING,
  model_display_name STRING,

  feature_schema_version STRING NOT NULL,
  prediction_schema_version STRING NOT NULL,

  prediction_timestamp TIMESTAMP NOT NULL,

  raw_prediction_json JSON,

  created_at TIMESTAMP NOT NULL
    DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY batch_date
CLUSTER BY order_id, model_version;
