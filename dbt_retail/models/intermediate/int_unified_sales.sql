WITH pos AS (
    SELECT * FROM {{ ref('stg_pos_transactions') }}
),
ecom AS (
    SELECT * FROM {{ ref('stg_ecommerce_orders') }}
),
unioned AS (
    SELECT * FROM pos
    UNION ALL
    SELECT * FROM ecom
),
product_costs AS (
    SELECT DISTINCT
        sku,
        product_name,
        category,
        brand,
        unit_cost
    FROM {{ ref('stg_erp_inventory') }}
)
SELECT
    u.sale_id,
    u.channel,
    u.store_id,
    u.store_name,
    u.region,
    u.register_id,
    u.sku,
    p.product_name,
    p.category,
    p.brand,
    u.customer_id,
    u.quantity,
    u.unit_price,
    u.discount_amount,
    u.net_amount,
    u.shipping_fee,
    ROUND(p.unit_cost * u.quantity, 2) AS cogs_amount,
    ROUND(u.net_amount - (p.unit_cost * u.quantity), 2) AS gross_margin_amount,
    CASE
        WHEN u.net_amount > 0 THEN ROUND(((u.net_amount - (p.unit_cost * u.quantity)) / u.net_amount) * 100, 2)
        ELSE 0.0
    END AS gross_margin_pct,
    u.payment_or_channel_detail,
    u.event_ts,
    CAST(u.event_ts AS DATE) AS sale_date
FROM unioned u
LEFT JOIN product_costs p ON u.sku = p.sku
