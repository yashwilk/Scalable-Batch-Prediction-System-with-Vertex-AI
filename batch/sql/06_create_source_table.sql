CREATE TABLE IF NOT EXISTS
  `PROJECT_ID.SOURCE_DATASET.orders`
(
  order_id STRING NOT NULL,
  customer_id STRING NOT NULL,
  order_timestamp TIMESTAMP NOT NULL,

  amount NUMERIC NOT NULL,
  currency STRING NOT NULL,

  billing_country STRING,
  shipping_country STRING,

  account_created_at TIMESTAMP,

  device_type STRING,
  payment_method STRING,

  previous_orders INT64,
  previous_declines INT64,

  is_fraud BOOL,

  ingestion_timestamp TIMESTAMP NOT NULL
    DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(order_timestamp)
CLUSTER BY customer_id, billing_country, shipping_country;
