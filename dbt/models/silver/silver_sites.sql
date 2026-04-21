{{ config(
    materialized='incremental',
    unique_key='message_uuid',
    incremental_strategy='delete+insert',
    schema='silver'
) }}

WITH source AS (
    SELECT
        message_uuid,
        raw_payload,
        ingest_time
    FROM {{ source('bronze', 'bronze_raw') }}
    WHERE mqtt_topic = 'sites'
)

{% if is_incremental() %}
    AND ingest_time > (SELECT COALESCE(MAX(ingest_time), '1900-01-01') FROM {{ this }})
{% endif %}

SELECT
    message_uuid,
    (raw_payload->>'ts')::timestamptz AS event_time,
    raw_payload->>'Site_ID' AS site_id,
    raw_payload->>'Fleet' AS fleet,
    SPLIT_PART(raw_payload->>'Location', ',', 1)::double precision AS latitude,
    SPLIT_PART(raw_payload->>'Location', ',', 2)::double precision AS longitude,
    CASE WHEN (raw_payload->>'AC_Power_MW')::double precision < -900 THEN NULL
         ELSE (raw_payload->>'AC_Power_MW')::double precision END AS ac_power_mw,
    CASE WHEN (raw_payload->>'MWac')::double precision < -900 THEN NULL
         ELSE (raw_payload->>'MWac')::double precision END AS mwac,
    CASE WHEN (raw_payload->>'MWdc')::double precision < -900 THEN NULL
         ELSE (raw_payload->>'MWdc')::double precision END AS mwdc,
    (raw_payload->>'Energy_Today_MWh')::double precision AS energy_today_mwh,
    (raw_payload->>'Performance_Ratio')::double precision AS performance_ratio,
    (raw_payload->>'Availability_%')::double precision AS availability_pct,
    (raw_payload->>'POA_Irradiance_Wm2')::double precision AS poa_irradiance_wm2,
    (raw_payload->>'Active_Alarms')::integer AS active_alarms,
    NOW() AS processed_at
FROM source
