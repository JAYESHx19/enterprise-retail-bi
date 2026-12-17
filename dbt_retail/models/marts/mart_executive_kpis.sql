SELECT
    sale_date,
    channel,
    region,
    category,
    COUNT(DISTINCT sale_id) AS order_count,
    SUM(quantity) AS units_sold,
    ROUND(SUM(net_amount), 2) AS net_revenue,
    ROUND(SUM(discount_amount), 2) AS total_discounts,
    ROUND(SUM(cogs_amount), 2) AS total_cogs,
    ROUND(SUM(gross_margin_amount), 2) AS gross_margin,
    ROUND((SUM(gross_margin_amount) / NULLIF(SUM(net_amount), 0)) * 100, 2) AS gross_margin_pct
FROM {{ ref('fct_retail_sales') }}
GROUP BY 1, 2, 3, 4
