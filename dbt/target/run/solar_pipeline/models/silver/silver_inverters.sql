
      
  
    

  create  table "de_solar"."silver_silver"."silver_inverters__dbt_tmp"
  
  
    as
  
  (
    

WITH source AS (
    SELECT
        message_uuid,
        raw_payload,
        ingest_time
    FROM "de_solar"."public"."bronze_raw"
    WHERE mqtt_topic = 'inverters'
)



SELECT
    message_uuid,
    (raw_payload->>'ts')::timestamptz AS event_time,
    raw_payload->>'Inverter_ID' AS inverter_id,
    raw_payload->>'Site_ID' AS site_id,
    raw_payload->>'Fleet' AS fleet,
    raw_payload->>'Model' AS model,
    raw_payload->>'Status' AS status,
    SPLIT_PART(raw_payload->>'Location', ',', 1)::double precision AS latitude,
    SPLIT_PART(raw_payload->>'Location', ',', 2)::double precision AS longitude,
    (raw_payload->>'Output_AC_Power_kW')::double precision AS output_ac_power_kw,
    (raw_payload->>'Efficiency_%')::double precision AS efficiency_pct,
    (raw_payload->>'Energy_Today_kWh')::double precision AS energy_today_kwh,
    NOW() AS processed_at
FROM source
  );
  
  