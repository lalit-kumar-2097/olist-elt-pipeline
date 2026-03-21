WITH reviews AS (
    SELECT * FROM {{ ref('stg_order_reviews') }}
),

orders AS (
    SELECT order_id, customer_id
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
        r.review_id,
        r.order_id,

        -- FKs
        c.customer_key,
        d.date_key              AS review_date_key,

        -- Measures
        r.review_score,

        DATEDIFF(
            day,
            r.review_creation_date,
            r.review_answer_timestamp
        )                       AS review_response_days,

        -- Content
        r.review_comment_title,
        r.review_comment_message,

        r.is_incomplete_record

    FROM reviews r

    LEFT JOIN orders o
        ON r.order_id = o.order_id

    LEFT JOIN customers c
        ON o.customer_id = c.customer_id

    LEFT JOIN dim_date d
        ON DATE(r.review_creation_date) = d.full_date
)

SELECT * FROM final