-- Очистка данных о пилотах

{{ config(materialized='view') }}

SELECT
    session_key,
    driver_number,
    TRIM(full_name) AS full_name,
    TRIM(name_acronym) AS name_acronym,
    TRIM(team_name) AS team_name,
    TRIM(team_colour) AS team_colour,
    TRIM(country_code) AS country_code

FROM {{ source('f1_raw', 'drivers') }}

WHERE full_name IS NOT NULL
  AND TRIM(full_name) <> ''
  AND team_name IS NOT NULL
  AND TRIM(team_name) <> ''