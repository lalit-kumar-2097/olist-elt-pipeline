{{ 
    config(
        materialized = 'incremental',
        on_schema_change = 'fail'
    )
}}

WITH raw_data AS (
    SELECT * FROM {{ ref('stg_order_reviews') }}
)
SELECT
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp,
    is_incomplete_record
FROM raw_data
WHERE review_id IS NOT NULL
{% if is_incremental() %}
    AND review_id NOT IN (SELECT review_id FROM {{ this }})
    AND review_creation_date > (SELECT MAX(review_creation_date) FROM {{ this}})
{% endif %}