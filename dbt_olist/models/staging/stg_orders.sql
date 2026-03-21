WITH source AS (

    SELECT *
    FROM {{ source('staging', 'ORDERS') }}

),

cleaned AS (

    SELECT
        source.order_id                        AS order_id,
        source.customer_id                     AS customer_id,
        LOWER(source.order_status)             AS order_status,

        source.order_purchase_timestamp        AS order_purchase_timestamp,
        source.order_approved_at               AS order_approved_at,
        source.order_delivered_carrier_date    AS order_delivered_carrier_date,
        source.order_delivered_customer_date   AS order_delivered_customer_date,
        source.order_estimated_delivery_date   AS order_estimated_delivery_date,

        source.is_incomplete_record            AS is_incomplete_record,
        source.has_status_delivery_conflict    AS has_status_delivery_conflict,
        source.has_missing_approval_timestamp  AS has_missing_approval_timestamp

    FROM source

)

SELECT *
FROM cleaned