WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

order_items_agg AS (
    SELECT
        order_id,
        COUNT(order_item_id)        AS item_count,
        SUM(price + freight_value)  AS order_total_value
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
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
        o.order_id,

        c.customer_key,

        -- Date FKs
        pd.date_key     AS purchase_date_key,
        dd.date_key     AS delivered_date_key,
        ed.date_key     AS estimated_delivery_date_key,

        o.order_status,

        COALESCE(oi.item_count, 0)          AS item_count,
        COALESCE(oi.order_total_value, 0)   AS order_total_value,

        -- Delivery metrics
        DATEDIFF(
            day,
            o.order_purchase_timestamp,
            o.order_delivered_customer_date
        )                                   AS delivery_days,

        DATEDIFF(
            day,
            o.order_estimated_delivery_date,
            o.order_delivered_customer_date
        )                                   AS delay_days,      -- positive = late, negative = early

        -- Data quality flags carried forward
        o.is_incomplete_record,
        o.has_status_delivery_conflict,
        o.has_missing_approval_timestamp

    FROM orders o

    LEFT JOIN customers c
        ON o.customer_id = c.customer_id

    LEFT JOIN order_items_agg oi
        ON o.order_id = oi.order_id

    LEFT JOIN dim_date pd
        ON DATE(o.order_purchase_timestamp) = pd.full_date

    LEFT JOIN dim_date dd
        ON DATE(o.order_delivered_customer_date) = dd.full_date

    LEFT JOIN dim_date ed
        ON DATE(o.order_estimated_delivery_date) = ed.full_date
)

SELECT * FROM final