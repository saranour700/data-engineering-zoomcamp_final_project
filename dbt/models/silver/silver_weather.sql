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
    WHERE mqtt_topic = 'weather'
)

{% if is_incremental() %}
    AND ingest_time > (SELECT COALESCE(MAX(ingest_time), '1900-01-01') FROM {{ this }})
{% endif %}

SELECT
    message_uuid,
    (raw_payload->>'ts')::timestamptz AS event_time,
    (raw_payload->>'Ambient_Temperature_C')::double precision AS ambient_temperature_c,
    NOW() AS processed_at
FROM source
