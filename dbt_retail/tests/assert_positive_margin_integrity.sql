-- Singular dbt test: verify no SKU has negative unit economics in fct_retail_sales
SELECT
    sale_id,
    sku,
    net_amount,
    cogs_amount,
    gross_margin_amount
FROM {{ ref('fct_retail_sales') }}
WHERE net_amount < 0 OR cogs_amount < 0
