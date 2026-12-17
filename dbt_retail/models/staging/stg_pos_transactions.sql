SELECT
    TRIM(transaction_id) AS sale_id,
    'POS' AS channel,
    TRIM(store_id) AS store_id,
    TRIM(store_name) AS store_name,
    TRIM(region) AS region,
    TRIM(register_id) AS register_id,
    TRIM(sku) AS sku,
    TRIM(customer_id) AS customer_id,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(unit_price AS DOUBLE) AS unit_price,
    CAST(discount_amount AS DOUBLE) AS discount_amount,
    CAST(net_amount AS DOUBLE) AS net_amount,
    0.0 AS shipping_fee,
    TRIM(payment_method) AS payment_or_channel_detail,
    CAST(transaction_ts AS TIMESTAMPTZ) AS event_ts,
    _batch_id,
    _ingested_at
FROM {{ source('raw_retail', 'pos_transactions') }}
WHERE transaction_id IS NOT NULL
  AND quantity > 0
