-- Подготовка данных о посещениях пит-лейна

{{ config(materialized='view') }}

SELECT
    id,
    session_key,
    driver_number,
    lap_number,
    pit_duration,
    date AS pit_stop_timestamp,

    CASE
        WHEN pit_duration IS NULL THEN 'unknown'
        WHEN pit_duration < 20 THEN 'very_fast'
        WHEN pit_duration < 30 THEN 'normal'
        WHEN pit_duration < 60 THEN 'slow'
        ELSE 'very_slow'
    END AS pit_stop_category

FROM {{ source('f1_raw', 'pit_stops') }}

WHERE lap_number > 0
  AND (pit_duration IS NULL OR pit_duration > 0)