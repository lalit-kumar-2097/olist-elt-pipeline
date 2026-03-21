WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'PRODUCTS') }}    
),
cleaned AS (
    SELECT
        product_id                    AS product_id,
        product_category_name         AS product_category_name,
        product_name_length           AS product_name_length,
        product_description_length    AS product_description_length,
        product_photos_qty            AS product_photos_qty,
        product_weight_g              AS product_weight_g,
        product_length_cm             AS product_length_cm,
        product_height_cm             AS product_height_cm,
        product_width_cm              AS product_width_cm,
        is_incomplete_record          AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned