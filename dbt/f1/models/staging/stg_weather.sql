-- Очистка и обогащение погодных данных
{{ config(materialized='view') }}
SELECT
    id,
    session_key,
    date AS weather_timestamp,
    air_temperature,
    track_temperature,
    humidity,
    pressure,
    wind_speed,
     CASE
        WHEN wind_direction = 360 THEN 0
        ELSE wind_direction
    END AS wind_direction,
    rainfall,
    track_temperature - air_temperature
        AS temperature_difference,

    CASE
        WHEN rainfall IS TRUE THEN 'rainy'
        WHEN rainfall IS NULL THEN 'unknown'
        WHEN track_temperature >= 40 THEN 'hot_track'
        WHEN air_temperature <= 10 THEN 'cold'
        ELSE 'normal'
    END AS weather_condition

FROM {{ source('f1_raw', 'weather') }}

WHERE air_temperature BETWEEN -20 AND 60
  AND track_temperature BETWEEN -20 AND 90
  AND humidity BETWEEN 0 AND 100
  AND pressure BETWEEN 700 AND 1100
  AND wind_speed BETWEEN 0 AND 100
  AND (
      wind_direction IS NULL
      OR wind_direction BETWEEN 0 AND 360
  )