SELECT
    e.sku,
    e.product_name,
    e.category,
    e.brand,
    e.store_id,
    e.stock_on_hand,
    e.reorder_point,
    e.supplier_id,
    e.lead_time_days,
    CASE
        WHEN e.stock_on_hand <= (e.reorder_point * 0.5) THEN 'CRITICAL'
        WHEN e.stock_on_hand <= e.reorder_point THEN 'REORDER'
        ELSE 'HEALTHY'
    END AS stock_status,
    ROUND(e.stock_on_hand * e.unit_cost, 2) AS inventory_value_cost
FROM {{ ref('stg_erp_inventory') }} e
