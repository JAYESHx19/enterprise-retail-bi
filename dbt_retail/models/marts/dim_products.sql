SELECT DISTINCT
    sku,
    product_name,
    category,
    brand,
    unit_cost,
    list_price,
    ROUND(((list_price - unit_cost) / NULLIF(list_price, 0)) * 100, 2) AS target_margin_pct
FROM {{ ref('stg_erp_inventory') }}
