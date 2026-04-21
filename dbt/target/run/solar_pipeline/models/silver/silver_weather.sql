
      
  
    

  create  table "de_solar"."silver_silver"."silver_weather__dbt_tmp"
  
  
    as
  
  (
    

WITH source AS (
    SELECT
        message_uuid,
        raw_payload,
        ingest_time
    FROM "de_solar"."public"."bronze_raw"
    WHERE mqtt_topic = 'weather'
)



SELECT
    message_uuid,
    (raw_payload->>'ts')::timestamptz AS event_time,
    (raw_payload->>'Ambient_Temperature_C')::double precision AS ambient_temperature_c,
    NOW() AS processed_at
FROM source
  );
  
  