WITH raw_data AS (
    SELECT * FROM {{ source('staging', 'GEOLOCATION') }}    
),
cleaned AS (
    SELECT
        geolocation_zip_code_prefix   AS geolocation_zip_code_prefix,
        geolocation_lat               AS geolocation_lat,
        geolocation_lng               AS geolocation_lng,
        geolocation_city              AS geolocation_city,
        geolocation_state             AS geolocation_state,
        is_incomplete_record          AS is_incomplete_record
    FROM raw_data
)
SELECT * FROM cleaned