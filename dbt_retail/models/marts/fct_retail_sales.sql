SELECT
    s.sale_id,
    s.sale_date,
    s.event_ts,
    s.channel,
    s.store_id,
    s.store_name,
    s.region,
    s.sku,
    s.product_name,
    s.category,
    s.brand,
    s.customer_id,
    c.loyalty_tier,
    s.quantity,
    s.unit_price,
    s.discount_amount,
    s.net_amount,
    s.cogs_amount,
    s.gross_margin_amount,
    s.gross_margin_pct,
    s.payment_or_channel_detail
FROM {{ ref('int_unified_sales') }} s
LEFT JOIN {{ ref('stg_loyalty_crm') }} c ON s.customer_id = c.customer_id
