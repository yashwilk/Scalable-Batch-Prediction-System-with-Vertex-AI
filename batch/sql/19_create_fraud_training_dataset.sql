/*
Creates the fraud model training dataset.

Source table:
    {{SOURCE_TABLE}}

Destination table:
    Supplied by the Python BigQuery QueryJobConfig.

BigQuery query parameters:
    @training_start_date
    @training_end_date
    @validation_days
    @test_days
    @minimum_previous_orders
    @feature_schema_version
*/

WITH source_orders AS (
    SELECT
        CAST(order_id AS STRING) AS order_id,
        CAST(customer_id AS STRING) AS customer_id,
        TIMESTAMP(order_timestamp) AS order_timestamp,

        SAFE_CAST(amount AS FLOAT64) AS amount,

        SAFE_CAST(
            account_age_days AS INT64
        ) AS account_age_days,

        SAFE_CAST(
            previous_orders AS INT64
        ) AS previous_orders,

        SAFE_CAST(
            previous_declines AS INT64
        ) AS previous_declines,

        UPPER(
            TRIM(CAST(billing_country AS STRING))
        ) AS billing_country,

        UPPER(
            TRIM(CAST(shipping_country AS STRING))
        ) AS shipping_country,

        LOWER(
            TRIM(CAST(device_type AS STRING))
        ) AS device_type,

        LOWER(
            TRIM(CAST(payment_method AS STRING))
        ) AS payment_method,

        SAFE_CAST(is_fraud AS INT64) AS is_fraud

    FROM `{{SOURCE_TABLE}}`

    WHERE DATE(order_timestamp) >= @training_start_date
      AND DATE(order_timestamp) < @training_end_date
),

cleaned_orders AS (
    SELECT
        order_id,
        customer_id,
        order_timestamp,

        amount,
        account_age_days,
        previous_orders,
        previous_declines,

        SAFE_DIVIDE(
            previous_declines,
            NULLIF(previous_orders, 0)
        ) AS decline_rate,

        CASE
            WHEN billing_country IS NULL
                OR shipping_country IS NULL
            THEN 0

            WHEN billing_country != shipping_country
            THEN 1

            ELSE 0
        END AS country_mismatch,

        COALESCE(
            NULLIF(device_type, ''),
            'unknown'
        ) AS device_type,

        COALESCE(
            NULLIF(payment_method, ''),
            'unknown'
        ) AS payment_method,

        is_fraud

    FROM source_orders

    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND order_timestamp IS NOT NULL

      AND amount IS NOT NULL
      AND amount >= 0

      AND account_age_days IS NOT NULL
      AND account_age_days >= 0

      AND previous_orders IS NOT NULL
      AND previous_orders >= @minimum_previous_orders

      AND previous_declines IS NOT NULL
      AND previous_declines >= 0
      AND previous_declines <= previous_orders

      AND is_fraud IN (0, 1)
),

deduplicated_orders AS (
    SELECT
        *

    FROM cleaned_orders

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY order_timestamp DESC
    ) = 1
),

split_boundaries AS (
    SELECT
        TIMESTAMP_SUB(
            TIMESTAMP(@training_end_date),
            INTERVAL @test_days DAY
        ) AS test_start_timestamp,

        TIMESTAMP_SUB(
            TIMESTAMP(@training_end_date),
            INTERVAL (
                @validation_days + @test_days
            ) DAY
        ) AS validation_start_timestamp
)

SELECT
    orders.order_id,
    orders.customer_id,
    orders.order_timestamp,

    orders.amount,
    orders.account_age_days,
    orders.previous_orders,
    orders.previous_declines,

    COALESCE(
        orders.decline_rate,
        0.0
    ) AS decline_rate,

    orders.country_mismatch,
    orders.device_type,
    orders.payment_method,

    orders.is_fraud,

    CASE
        WHEN orders.order_timestamp
            >= boundaries.test_start_timestamp
        THEN 'TEST'

        WHEN orders.order_timestamp
            >= boundaries.validation_start_timestamp
        THEN 'VALIDATION'

        ELSE 'TRAIN'
    END AS dataset_split,

    @feature_schema_version AS feature_schema_version,

    CURRENT_TIMESTAMP() AS dataset_created_at

FROM deduplicated_orders AS orders

CROSS JOIN split_boundaries AS boundaries
