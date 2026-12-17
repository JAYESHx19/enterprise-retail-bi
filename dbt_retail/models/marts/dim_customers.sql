SELECT
    c.customer_id,
    c.loyalty_tier,
    c.lifetime_points,
    c.email_opt_in,
    c.preferred_channel,
    c.return_rate_pct,
    COUNT(s.sale_id) AS total_orders,
    COALESCE(ROUND(SUM(s.net_amount), 2), 0.0) AS lifetime_spend,
    COALESCE(ROUND(SUM(s.gross_margin_amount), 2), 0.0) AS lifetime_margin
FROM {{ ref('stg_loyalty_crm') }} c
LEFT JOIN {{ ref('int_unified_sales') }} s ON c.customer_id = s.customer_id
GROUP BY 1, 2, 3, 4, 5, 6
