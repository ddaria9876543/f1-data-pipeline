-- Сводная витрина: одна строка = одна гонка

{{ config(materialized='table') }}

WITH race_sessions AS (

    SELECT
        s.session_key,
        s.year,
        s.circuit_short_name,
        s.country_name

    FROM {{ ref('stg_sessions') }} AS s

    WHERE s.session_type = 'Race'
      AND s.session_name = 'Race'
      AND EXISTS (
          SELECT 1
          FROM {{ ref('int_race_final_positions') }} AS fp
          WHERE fp.session_key = s.session_key
      )

),

winners AS (

    SELECT
        fp.session_key,
        d.full_name AS winner_name,
        d.name_acronym AS winner_acronym,
        d.team_name AS winner_team

    FROM {{ ref('int_race_final_positions') }} AS fp

    INNER JOIN {{ ref('stg_drivers') }} AS d
        ON fp.session_key = d.session_key
       AND fp.driver_number = d.driver_number

    WHERE fp.final_position = 1

),

ranked_fastest_laps AS (

    SELECT
        l.session_key,
        l.driver_number,
        l.lap_number,
        l.lap_duration,

        ROW_NUMBER() OVER (
            PARTITION BY l.session_key
            ORDER BY
                l.lap_duration ASC,
                l.driver_number ASC,
                l.lap_number ASC
        ) AS lap_rank

    FROM {{ ref('stg_laps') }} AS l

    INNER JOIN race_sessions AS rs
        ON l.session_key = rs.session_key

    WHERE l.lap_duration > 0
      AND l.lap_duration < 300
      AND l.is_pit_out_lap IS FALSE

),

fastest_laps AS (

    SELECT
        rfl.session_key,
        d.full_name AS fastest_lap_driver,
        d.team_name AS fastest_lap_team,
        rfl.lap_number AS fastest_lap_number,

        ROUND(
            rfl.lap_duration::numeric, 3
        ) AS fastest_lap_sec

    FROM ranked_fastest_laps AS rfl

    INNER JOIN {{ ref('stg_drivers') }} AS d
        ON rfl.session_key = d.session_key
       AND rfl.driver_number = d.driver_number

    WHERE rfl.lap_rank = 1

),

pit_stop_statistics AS (

    SELECT
        session_key,

        COUNT(*) AS total_pit_stops,

        COUNT(DISTINCT driver_number)
            AS drivers_with_pit_stops,

        ROUND(
            AVG(pit_duration)::numeric, 2
        ) AS avg_pit_duration_sec,

        ROUND(
            MIN(pit_duration)::numeric, 2
        ) AS fastest_pit_stop_sec,

        ROUND(
            MAX(pit_duration)::numeric, 2
        ) AS slowest_pit_stop_sec

    FROM {{ ref('stg_pit_stops') }}

    WHERE pit_duration > 0
      AND pit_duration < 60

    GROUP BY session_key

),

weather_statistics AS (

    SELECT
        session_key,

        ROUND(
            AVG(air_temperature)::numeric, 2
        ) AS avg_air_temperature,

        ROUND(
            AVG(track_temperature)::numeric, 2
        ) AS avg_track_temperature,

        ROUND(
            AVG(humidity)::numeric, 2
        ) AS avg_humidity,

        ROUND(
            AVG(pressure)::numeric, 2
        ) AS avg_pressure,

        ROUND(
            AVG(wind_speed)::numeric, 2
        ) AS avg_wind_speed,

        BOOL_OR(rainfall) AS had_rain

    FROM {{ ref('stg_weather') }}

    GROUP BY session_key

)

SELECT
    rs.session_key,
    rs.year,
    rs.circuit_short_name,
    rs.country_name,

    w.winner_name,
    w.winner_acronym,
    w.winner_team,

    fl.fastest_lap_driver,
    fl.fastest_lap_team,
    fl.fastest_lap_number,
    fl.fastest_lap_sec,

    ps.total_pit_stops,
    ps.drivers_with_pit_stops,
    ps.avg_pit_duration_sec,
    ps.fastest_pit_stop_sec,
    ps.slowest_pit_stop_sec,

    ws.avg_air_temperature,
    ws.avg_track_temperature,
    ws.avg_humidity,
    ws.avg_pressure,
    ws.avg_wind_speed,
    ws.had_rain

FROM race_sessions AS rs

LEFT JOIN winners AS w
    ON rs.session_key = w.session_key

LEFT JOIN fastest_laps AS fl
    ON rs.session_key = fl.session_key

LEFT JOIN pit_stop_statistics AS ps
    ON rs.session_key = ps.session_key

LEFT JOIN weather_statistics AS ws
    ON rs.session_key = ws.session_key

ORDER BY
    rs.year DESC,
    rs.circuit_short_name