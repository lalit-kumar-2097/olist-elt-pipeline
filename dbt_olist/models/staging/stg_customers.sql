WITH raw_data AS (
    SELECT * FROM {{source('staging', 'CUSTOMERS')}}
),
cleaned AS (
    SELECT 
        customer_id                  AS customer_id,
        customer_unique_id           AS customer_unique_id,
        customer_zip_code_prefix     AS customer_zip_code_prefix,
        customer_city                AS customer_city,
        customer_state               AS customer_state,
        is_incomplete_record         AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned

