SELECT
    TRIM(order_id) AS sale_id,
    'eCommerce' AS channel,
    'WEB-001' AS store_id,
    'Online Storefront' AS store_name,
    TRIM(region) AS region,
    TRIM(session_id) AS register_id,
    TRIM(sku) AS sku,
    TRIM(customer_id) AS customer_id,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(unit_price AS DOUBLE) AS unit_price,
    CAST(discount_amount AS DOUBLE) AS discount_amount,
    CAST(net_amount AS DOUBLE) AS net_amount,
    CAST(shipping_fee AS DOUBLE) AS shipping_fee,
    TRIM(acquisition_channel) AS payment_or_channel_detail,
    CAST(order_ts AS TIMESTAMPTZ) AS event_ts,
    _batch_id,
    _ingested_at
FROM {{ source('raw_retail', 'ecommerce_orders') }}
WHERE order_id IS NOT NULL
  AND quantity > 0
