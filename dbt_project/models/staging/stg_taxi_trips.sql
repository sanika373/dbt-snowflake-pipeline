-- models/staging/stg_taxi_trips.sql
-- Cleans and casts raw taxi trip data.
-- Filters out invalid records before any business logic is applied.

WITH source AS (
    SELECT * FROM {{ source('raw', 'taxi_trips_raw') }}
),

cleaned AS (
    SELECT
        -- Timestamps
        PICKUP_DATETIME::TIMESTAMP_NTZ   AS pickup_datetime,
        DROPOFF_DATETIME::TIMESTAMP_NTZ  AS dropoff_datetime,

        -- Location IDs
        PICKUP_LOCATION_ID::INT          AS pickup_location_id,
        DROPOFF_LOCATION_ID::INT         AS dropoff_location_id,

        -- Trip attributes
        PASSENGER_COUNT::INT             AS passenger_count,
        TRIP_DISTANCE::FLOAT             AS trip_distance,
        RATE_CODE_ID::INT                AS rate_code_id,

        -- Financials
        FARE_AMOUNT::FLOAT               AS fare_amount,
        TIP_AMOUNT::FLOAT                AS tip_amount,
        TOTAL_AMOUNT::FLOAT              AS total_amount,

        -- Payment (1=Credit, 2=Cash, 3=No charge, 4=Dispute)
        PAYMENT_TYPE::INT                AS payment_type,

        -- Metadata
        _LOADED_AT                       AS loaded_at

    FROM source

    -- Remove clearly invalid records
    WHERE
        PICKUP_DATETIME IS NOT NULL
        AND DROPOFF_DATETIME IS NOT NULL
        AND DROPOFF_DATETIME > PICKUP_DATETIME       -- dropoff must be after pickup
        AND TRIP_DISTANCE > 0                        -- must have moved
        AND FARE_AMOUNT > 0                          -- must have a fare
        AND TOTAL_AMOUNT > 0
        AND PICKUP_LOCATION_ID IS NOT NULL
        AND DROPOFF_LOCATION_ID IS NOT NULL
)

SELECT * FROM cleaned
