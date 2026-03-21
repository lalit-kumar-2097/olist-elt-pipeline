WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'SELLERS') }}    
),
cleaned AS (
    SELECT
        seller_id                     AS seller_id,
        seller_zip_code_prefix        AS seller_zip_code_prefix,
        seller_city                   AS seller_city,
        seller_state                  AS seller_state,
        is_incomplete_record          AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned