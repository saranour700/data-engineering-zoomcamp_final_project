{{ config(materialized='table', schema='gold') }}

WITH daily_sites AS (
    SELECT
        DATE(event_time) AS date,
        AVG(ac_power_mw) AS avg_power_mw
    FROM {{ ref('silver_sites') }}
    GROUP BY 1
),
daily_weather AS (
    SELECT
        DATE(event_time) AS date,
        AVG(ambient_temperature_c) AS avg_temperature_c
    FROM {{ ref('silver_weather') }}
    GROUP BY 1
)
SELECT
    s.date,
    s.avg_power_mw,
    w.avg_temperature_c,
    NOW() AS updated_at
FROM daily_sites s
JOIN daily_weather w ON s.date = w.date
ORDER BY s.date DESC
