WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'PRODUCT_CATEGORY_NAME_TRANSLATION') }}    
),
cleaned AS (
    SELECT
        product_category_name             AS product_category_name,
        product_category_name_english     AS product_category_name_english,
        is_incomplete_record              AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned