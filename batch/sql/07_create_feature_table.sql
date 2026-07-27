CREATE TABLE IF NOT EXISTS
  `PROJECT_ID.OUTPUT_DATASET.batch_features`
(
  pipeline_run_id STRING NOT NULL,
  batch_date DATE NOT NULL,

  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,

  amount FLOAT64 NOT NULL,
  currency STRING,

  account_age_days INT64 NOT NULL,
  previous_orders INT64 NOT NULL,
  previous_declines INT64 NOT NULL,
  decline_rate FLOAT64 NOT NULL,
  country_mismatch INT64 NOT NULL,

  device_type STRING,
  payment_method STRING,

  feature_schema_version STRING NOT NULL,

  feature_created_at TIMESTAMP NOT NULL
    DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY batch_date
CLUSTER BY order_id, customer_id, feature_schema_version;
