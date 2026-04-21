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
    WHERE mqtt_topic = 'grid'
)

{% if is_incremental() %}
    AND ingest_time > (SELECT COALESCE(MAX(ingest_time), '1900-01-01') FROM {{ this }})
{% endif %}

SELECT
    message_uuid,
    (raw_payload->>'ts')::timestamptz AS event_time,
    raw_payload->>'Meter_ID' AS meter_id,
    raw_payload->>'Site_ID' AS site_id,
    raw_payload->>'Fleet' AS fleet,
    SPLIT_PART(raw_payload->>'Location', ',', 1)::double precision AS latitude,
    SPLIT_PART(raw_payload->>'Location', ',', 2)::double precision AS longitude,
    (raw_payload->>'Active_Power_MW')::double precision AS active_power_mw,
    (raw_payload->>'Frequency_Hz')::double precision AS frequency_hz,
    (raw_payload->>'Energy_Today_MWh')::double precision AS energy_today_mwh,
    NOW() AS processed_at
FROM source
