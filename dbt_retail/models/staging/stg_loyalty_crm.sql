SELECT
    TRIM(customer_id) AS customer_id,
    TRIM(loyalty_tier) AS loyalty_tier,
    CAST(lifetime_points AS INTEGER) AS lifetime_points,
    CAST(email_opt_in AS BOOLEAN) AS email_opt_in,
    TRIM(preferred_channel) AS preferred_channel,
    CAST(return_rate_pct AS DOUBLE) AS return_rate_pct,
    CAST(updated_ts AS TIMESTAMPTZ) AS updated_ts
FROM {{ source('raw_retail', 'loyalty_crm') }}
WHERE customer_id IS NOT NULL
