WITH raw_sellers AS (
    SELECT * FROM {{ ref('stg_sellers')}}
),
cleaned AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['seller_id']) }} AS seller_key,
        seller_id,

        seller_zip_code_prefix,
        TRIM(INITCAP(seller_city)) AS seller_city,
        TRIM(UPPER(seller_state)) AS seller_state,
        is_incomplete_record

    FROM raw_sellers
)
SELECT * FROM cleaned



-- seller_key                (PK, surrogate)
-- seller_id                 (natural key)

-- seller_zip_code_prefix
-- seller_city
-- seller_state
