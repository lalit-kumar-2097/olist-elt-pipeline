WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'ORDER_PAYMENTS') }}    
),
cleaned AS (
    SELECT
        order_id                  AS order_id,
        payment_sequential        AS payment_sequential,
        payment_type              AS payment_type,
        payment_installments      AS payment_installments,
        payment_value             AS payment_value,
        is_incomplete_record      AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned