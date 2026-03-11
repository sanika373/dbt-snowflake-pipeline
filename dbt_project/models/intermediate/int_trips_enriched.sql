-- models/intermediate/int_trips_enriched.sql
-- Adds business logic, derived metrics, and categorical flags
-- on top of the cleaned staging layer.

WITH staged AS (
    SELECT * FROM {{ ref('stg_taxi_trips') }}
),

enriched AS (
    SELECT
        *,

        -- Trip duration
        DATEDIFF('minute', pickup_datetime, dropoff_datetime)  AS trip_duration_minutes,

        -- Fare efficiency
        CASE
            WHEN trip_distance > 0 THEN ROUND(fare_amount / trip_distance, 2)
            ELSE NULL
        END AS fare_per_mile,

        -- Time of day bucket
        CASE
            WHEN HOUR(pickup_datetime) BETWEEN 6  AND 11 THEN 'Morning'
            WHEN HOUR(pickup_datetime) BETWEEN 12 AND 16 THEN 'Afternoon'
            WHEN HOUR(pickup_datetime) BETWEEN 17 AND 20 THEN 'Evening'
            ELSE 'Night'
        END AS time_of_day,

        -- Day of week
        DAYNAME(pickup_datetime) AS day_of_week,

        -- Is weekend?
        CASE
            WHEN DAYOFWEEK(pickup_datetime) IN (1, 7) THEN TRUE
            ELSE FALSE
        END AS is_weekend,

        -- Airport trip flag
        -- Zone IDs: 132=JFK, 138=LaGuardia, 1=EWR
        CASE
            WHEN pickup_location_id  IN (132, 138, 1)
              OR dropoff_location_id IN (132, 138, 1) THEN TRUE
            ELSE FALSE
        END AS is_airport_trip,

        -- Payment label
        CASE payment_type
            WHEN 1 THEN 'Credit Card'
            WHEN 2 THEN 'Cash'
            WHEN 3 THEN 'No Charge'
            WHEN 4 THEN 'Dispute'
            ELSE 'Unknown'
        END AS payment_type_label,

        -- Date only (for aggregations)
        DATE(pickup_datetime) AS pickup_date

    FROM staged

    -- Remove extreme outliers
    WHERE
        trip_duration_minutes BETWEEN 1 AND 1440   -- 1 min to 24 hrs
        AND trip_distance < 200                     -- no > 200 mile trips
        AND fare_amount < 1000                      -- no absurd fares
)

SELECT * FROM enriched
