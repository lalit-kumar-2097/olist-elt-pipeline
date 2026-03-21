-- WITH raw_products AS (
--     SELECT * FROM {{ ref('stg_products')}}
-- ),
-- cleaned AS (
--     SELECT
--         {{dbt_utils.generate_surrogate_key(['product_id'])}} AS product_key,
--         product_id,     -- natural key

--         TRIM(INITCAP(product_category_name))                AS product_category_name,
--         TRIM(INITCAP(product_category_name_english))        AS product_category_name_english,
        
--         product_weight_g,
--         product_length_cm,
--         product_height_cm,
--         product_width_cm,

--         product_photos_qty,
--         product_name_length,
--         product_description_length,

--         is_incomplete_record

--     FROM raw_products
-- )
-- SELECT * FROM cleaned



-- -- product_key               (PK, surrogate)
-- -- product_id                (natural key)

-- -- product_category_name
-- -- product_category_name_english

-- -- product_weight_g
-- -- product_length_cm
-- -- product_height_cm
-- -- product_width_cm
-- -- product_photos_qty
-- -- product_name_length
-- -- product_description_length

WITH raw_products AS (
    SELECT * FROM {{ ref('stg_products') }}
),

translation AS (
    SELECT
        product_category_name,
        product_category_name_english
    FROM {{ ref('stg_product_category_name_translation') }}
),

cleaned AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['p.product_id']) }} AS product_key,
        p.product_id,

        TRIM(INITCAP(p.product_category_name))          AS product_category_name,
        TRIM(INITCAP(t.product_category_name_english))  AS product_category_name_english,

        p.product_weight_g,
        p.product_length_cm,
        p.product_height_cm,
        p.product_width_cm,

        p.product_photos_qty,
        p.product_name_length,
        p.product_description_length,

        p.is_incomplete_record

    FROM raw_products p
    LEFT JOIN translation t
        ON p.product_category_name = t.product_category_name
)

SELECT * FROM cleaned