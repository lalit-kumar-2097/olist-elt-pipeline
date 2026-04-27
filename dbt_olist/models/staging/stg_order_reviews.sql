{{
    config(
        materialized='table',
        schema='staging'
    )
}}

WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'ORDER_REVIEWS') }}    
),
cleaned AS (
    SELECT
        review_id                 AS review_id,
        order_id                  AS order_id,
        review_score              AS review_score,
        review_comment_title      AS review_comment_title,
        review_comment_message    AS review_comment_message,
        review_creation_date      AS review_creation_date,
        review_answer_timestamp   AS review_answer_timestamp,
        is_incomplete_record      AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned