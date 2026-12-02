-- Подготовка данных о кругах

{{ config(materialized='view') }}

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
    date_start

FROM {{ source('f1_raw', 'laps') }}

WHERE lap_number > 0
  AND (lap_duration IS NULL OR lap_duration > 0)