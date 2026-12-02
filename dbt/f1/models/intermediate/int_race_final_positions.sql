-- Последние зафиксированные позиции пилотов в гонках

{{ config(materialized='view') }}

WITH ranked_positions AS (

    SELECT
        p.session_key,
        p.driver_number,
        p.position,

        ROW_NUMBER() OVER (
            PARTITION BY
                p.session_key,
                p.driver_number
            ORDER BY
                p.position_timestamp DESC
        ) AS position_rank

    FROM {{ ref('stg_positions') }} AS p

    INNER JOIN {{ ref('stg_sessions') }} AS s
        ON p.session_key = s.session_key

    WHERE s.session_type = 'Race'
      AND s.session_name = 'Race'

)

SELECT
    session_key,
    driver_number,
    position AS final_position

FROM ranked_positions

WHERE position_rank = 1