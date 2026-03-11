-- models/marts/mart_trip_summary.sql
-- Daily aggregated KPIs per pickup zone.
-- Uses incremental strategy so we only process new dates each run.

{{
  config(
    materialized   = 'incremental',
    unique_key     = ['pickup_date', 'pickup_location_id'],
    incremental_strategy = 'merge'
  )
}}

WITH enriched AS (
    SELECT * FROM {{ ref('int_trips_enriched') }}

    {% if is_incremental() %}
    -- On incremental runs, only process dates not yet in the table
    WHERE pickup_date > (SELECT MAX(pickup_date) FROM {{ this }})
    {% endif %}
),

aggregated AS (
    SELECT
        pickup_date,
        pickup_location_id,

        -- Volume
        COUNT(*)                                             AS total_trips,

        -- Revenue
        ROUND(SUM(total_amount), 2)                          AS total_revenue,
        ROUND(AVG(fare_amount), 2)                           AS avg_fare,
        ROUND(AVG(tip_amount), 2)                            AS avg_tip,
        ROUND(AVG(total_amount), 2)                          AS avg_total,

        -- Distance & Duration
        ROUND(AVG(trip_distance), 2)                         AS avg_distance_miles,
        ROUND(AVG(trip_duration_minutes), 1)                 AS avg_duration_minutes,
        ROUND(AVG(fare_per_mile), 2)                         AS avg_fare_per_mile,

        -- Airport share
        SUM(CASE WHEN is_airport_trip THEN 1 ELSE 0 END)     AS airport_trips,
        ROUND(
            100.0 * SUM(CASE WHEN is_airport_trip THEN 1 ELSE 0 END) / COUNT(*), 1
        )                                                    AS airport_trip_pct,

        -- Weekend share
        ROUND(
            100.0 * SUM(CASE WHEN is_weekend THEN 1 ELSE 0 END) / COUNT(*), 1
        )                                                    AS weekend_pct,

        -- Time of day breakdown
        SUM(CASE WHEN time_of_day = 'Morning'   THEN 1 ELSE 0 END) AS morning_trips,
        SUM(CASE WHEN time_of_day = 'Afternoon' THEN 1 ELSE 0 END) AS afternoon_trips,
        SUM(CASE WHEN time_of_day = 'Evening'   THEN 1 ELSE 0 END) AS evening_trips,
        SUM(CASE WHEN time_of_day = 'Night'     THEN 1 ELSE 0 END) AS night_trips,

        -- Payment mix
        ROUND(
            100.0 * SUM(CASE WHEN payment_type = 1 THEN 1 ELSE 0 END) / COUNT(*), 1
        )                                                    AS credit_card_pct,

        CURRENT_TIMESTAMP() AS _updated_at

    FROM enriched
    GROUP BY 1, 2
)

SELECT * FROM aggregated
