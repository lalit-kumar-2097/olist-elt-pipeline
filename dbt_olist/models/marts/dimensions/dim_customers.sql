WITH raw_cust AS (

    SELECT *
    FROM {{ ref('stg_customers') }}

),

cleaned AS (

    SELECT 
        {{ dbt_utils.generate_surrogate_key([
            'customer_id'
        ]) }}                               AS customer_key,

        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        TRIM(INITCAP(customer_city))              AS customer_city,
        TRIM(UPPER(customer_state))               AS customer_state

    FROM raw_cust
    WHERE is_incomplete_record = FALSE
)

SELECT *
FROM cleaned