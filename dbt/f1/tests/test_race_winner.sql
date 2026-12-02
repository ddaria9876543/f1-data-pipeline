-- Проверка наличия ровно одного победителя в гонке

SELECT
    session_key,
    COUNT(*) FILTER (
        WHERE final_position = 1
    ) AS winner_count

FROM {{ ref('int_race_final_positions') }}

GROUP BY session_key

HAVING COUNT(*) FILTER (
    WHERE final_position = 1
) <> 1