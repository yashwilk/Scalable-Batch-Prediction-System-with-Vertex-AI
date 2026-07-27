CREATE TABLE IF NOT EXISTS
  `PROJECT_ID.OUTPUT_DATASET.fraud_decisions`
(
  pipeline_run_id STRING NOT NULL,
  batch_date DATE NOT NULL,

  order_id STRING NOT NULL,

  fraud_probability FLOAT64 NOT NULL,

  decision STRING NOT NULL,
  decision_reason STRING NOT NULL,

  review_threshold FLOAT64 NOT NULL,
  reject_threshold FLOAT64 NOT NULL,

  model_resource_name STRING NOT NULL,
  model_version STRING,

  decision_rule_version STRING NOT NULL,

  decision_created_at TIMESTAMP NOT NULL,

  created_at TIMESTAMP NOT NULL
    DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY batch_date
CLUSTER BY decision, order_id, model_version;
