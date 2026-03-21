WITH payments AS (
    SELECT * FROM {{ ref('stg_order_payments') }}
),

orders AS (
    SELECT order_id, customer_id, order_purchase_timestamp
    FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT customer_id, customer_key
    FROM {{ ref('dim_customers') }}
),

dim_date AS (
    SELECT date_key, full_date
    FROM {{ ref('dim_date') }}
),

final AS (
    SELECT
        p.order_id,
        p.payment_sequential,

        -- FKs
        c.customer_key,
        d.date_key              AS purchase_date_key,

        -- Payment details
        p.payment_type,
        p.payment_installments,
        p.payment_value,

        p.is_incomplete_record

    FROM payments p

    LEFT JOIN orders o
        ON p.order_id = o.order_id

    LEFT JOIN customers c
        ON o.customer_id = c.customer_id

    LEFT JOIN dim_date d
        ON DATE(o.order_purchase_timestamp) = d.full_date
)

SELECT * FROM final