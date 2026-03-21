WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'ORDER_ITEMS') }}    
),
cleaned AS (
    SELECT
        order_id                  AS order_id,
        order_item_id             AS order_item_id,
        product_id                AS product_id,
        seller_id                 AS seller_id,
        shipping_limit_date       AS shipping_limit_date,
        price                     AS price,
        freight_value             AS freight_value,
        is_incomplete_record      AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned