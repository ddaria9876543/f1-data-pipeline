-- Проверка уникальности пилота внутри сессии

SELECT
    session_key,
    driver_number,
    COUNT(*) AS duplicate_count

FROM {{ ref('stg_drivers') }}

GROUP BY
    session_key,
    driver_number

HAVING COUNT(*) > 1