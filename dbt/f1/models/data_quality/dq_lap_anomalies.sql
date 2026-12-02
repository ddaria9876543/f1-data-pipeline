-- Выявление аномалий в данных о кругах

{{ config(materialized='table') }}

WITH classified_laps AS (

    SELECT
        session_key,
        driver_number,
        lap_number,
        lap_duration,
        duration_sector_1,
        duration_sector_2,
        duration_sector_3,
        i1_speed,
        i2_speed,
        st_speed,
        is_pit_out_lap,
        date_start,

        CASE
            WHEN session_key IS NULL
                THEN 'missing_session_key'

            WHEN driver_number IS NULL
                THEN 'missing_driver_number'

            WHEN lap_number IS NULL
                THEN 'missing_lap_number'

            WHEN lap_number <= 0
                THEN 'invalid_lap_number'

            WHEN lap_duration IS NULL
                THEN 'missing_lap_duration'

            WHEN lap_duration <= 0
                THEN 'non_positive_lap_duration'

            WHEN is_pit_out_lap IS NULL
                THEN 'unknown_pit_out_status'

            ELSE NULL
        END AS anomaly_reason

    FROM {{ source('f1_raw', 'laps') }}

)

SELECT *
FROM classified_laps
WHERE anomaly_reason IS NOT NULL