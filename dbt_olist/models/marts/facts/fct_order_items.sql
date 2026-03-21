WITH order_items AS (
    SELECT * FROM {{ ref('stg_order_items') }}
),

orders AS (
    SELECT order_id, customer_id, order_purchase_timestamp
    FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT customer_id, customer_key
    FROM {{ ref('dim_customers') }}
),

products AS (
    SELECT product_id, product_key
    FROM {{ ref('dim_products') }}
),

sellers AS (
    SELECT seller_id, seller_key
    FROM {{ ref('dim_sellers') }}
),

dim_date AS (
    SELECT date_key, full_date
    FROM {{ ref('dim_date') }}
),

final AS (
    SELECT
        oi.order_id,
        oi.order_item_id,

        -- Surrogate FKs
        c.customer_key,
        p.product_key,
        s.seller_key,
        d.date_key          AS purchase_date_key,

        -- Measures
        oi.price,
        oi.freight_value,
        oi.price + oi.freight_value     AS total_item_value,

        oi.shipping_limit_date,
        oi.is_incomplete_record

    FROM order_items oi

    LEFT JOIN orders o
        ON oi.order_id = o.order_id

    LEFT JOIN customers c
        ON o.customer_id = c.customer_id

    LEFT JOIN products p
        ON oi.product_id = p.product_id

    LEFT JOIN sellers s
        ON oi.seller_id = s.seller_id

    LEFT JOIN dim_date d
        ON DATE(o.order_purchase_timestamp) = d.full_date
)

SELECT * FROM final