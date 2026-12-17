SELECT
    TRIM(CAST(erp_record_id AS VARCHAR)) AS erp_record_id,
    TRIM(sku) AS sku,
    TRIM(product_name) AS product_name,
    TRIM(category) AS category,
    TRIM(brand) AS brand,
    TRIM(store_id) AS store_id,
    CAST(unit_cost AS DOUBLE) AS unit_cost,
    CAST(list_price AS DOUBLE) AS list_price,
    CAST(stock_on_hand AS INTEGER) AS stock_on_hand,
    CAST(reorder_point AS INTEGER) AS reorder_point,
    TRIM(supplier_id) AS supplier_id,
    CAST(lead_time_days AS INTEGER) AS lead_time_days,
    CAST(snapshot_ts AS TIMESTAMPTZ) AS snapshot_ts
FROM {{ source('raw_retail', 'erp_inventory') }}
WHERE sku IS NOT NULL
