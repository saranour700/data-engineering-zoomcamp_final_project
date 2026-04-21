
  
    

  create  table "de_solar"."silver_gold"."gold_inverter_performance__dbt_tmp"
  
  
    as
  
  (
    

SELECT
    i.site_id,
    i.inverter_id,
    i.model,
    DATE(i.event_time) AS date,
    AVG(i.output_ac_power_kw) AS avg_output_power_kw,
    AVG(i.efficiency_pct) AS avg_efficiency_pct,
    SUM(i.energy_today_kwh) AS total_energy_kwh,
    COUNT(*) AS readings_count
FROM "de_solar"."silver_silver"."silver_inverters" i
GROUP BY 1, 2, 3, 4
ORDER BY date DESC, site_id, inverter_id
  );
  