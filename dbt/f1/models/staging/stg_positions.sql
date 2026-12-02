-- Очистка истории позиций пилотов

{{ config(materialized='view') }}

SELECT
    id,
    session_key,
    driver_number,
    date AS position_timestamp,
    position

FROM {{ source('f1_raw', 'positions') }}

WHERE position IS NOT NULL
  AND position BETWEEN 1 AND 30