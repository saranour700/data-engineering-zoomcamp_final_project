
      
  
    

  create  table "de_solar"."silver_silver"."silver_grid__dbt_tmp"
  
  
    as
  
  (
    

WITH source AS (
    SELECT
        message_uuid,
        raw_payload,
        ingest_time
    FROM "de_solar"."public"."bronze_raw"
    WHERE mqtt_topic = 'grid'
)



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
  );
  
  