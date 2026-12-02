-- Витрина: сравнение команд по сезонам

{{ config(materialized='table') }}

WITH race_sessions AS (

    SELECT
        session_key,
        year

    FROM {{ ref('stg_sessions') }}

    WHERE session_type = 'Race'
      AND session_name = 'Race'

),

driver_race_results AS (

    SELECT
        rs.year,
        fp.session_key,
        fp.driver_number,
        d.team_name,
        fp.final_position

    FROM {{ ref('int_race_final_positions') }} AS fp

    INNER JOIN race_sessions AS rs
        ON fp.session_key = rs.session_key

    INNER JOIN {{ ref('stg_drivers') }} AS d
        ON fp.session_key = d.session_key
       AND fp.driver_number = d.driver_number

),

team_results AS (

    SELECT
        year,
        team_name,

        COUNT(DISTINCT session_key) AS races_count,

        AVG(final_position) AS avg_position,

        COUNT(*) FILTER (
            WHERE final_position = 1
        ) AS wins,

        COUNT(*) FILTER (
            WHERE final_position <= 3
        ) AS podiums,

        COUNT(*) FILTER (
            WHERE final_position <= 10
        ) AS points_finishes

    FROM driver_race_results

    GROUP BY
        year,
        team_name

),

team_lap_statistics AS (

    SELECT
        rs.year,
        d.team_name,

        AVG(l.lap_duration) AS avg_lap_time_sec,

        MIN(l.lap_duration) AS best_lap_time_sec

    FROM {{ ref('stg_laps') }} AS l

    INNER JOIN race_sessions AS rs
        ON l.session_key = rs.session_key

    INNER JOIN {{ ref('stg_drivers') }} AS d
        ON l.session_key = d.session_key
       AND l.driver_number = d.driver_number

    WHERE l.lap_duration > 0
      AND l.lap_duration < 300
      AND l.is_pit_out_lap IS FALSE

    GROUP BY
        rs.year,
        d.team_name

)

SELECT
    tr.year,
    tr.team_name,
    tr.races_count,

    ROUND(
        tr.avg_position::numeric, 2
    ) AS avg_position,

    tr.wins,
    tr.podiums,
    tr.points_finishes,

    ROUND(
        tls.avg_lap_time_sec::numeric, 3
    ) AS avg_lap_time_sec,

    ROUND(
        tls.best_lap_time_sec::numeric, 3
    ) AS best_lap_time_sec

FROM team_results AS tr

LEFT JOIN team_lap_statistics AS tls
    ON tr.year = tls.year
   AND tr.team_name = tls.team_name

ORDER BY
    tr.year DESC,
    avg_position ASC