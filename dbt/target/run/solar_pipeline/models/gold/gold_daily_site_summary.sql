
  
    

  create  table "de_solar"."silver_gold"."gold_daily_site_summary__dbt_tmp"
  
  
    as
  
  (
    

SELECT
    DATE(s.event_time) AS date,
    s.site_id,
    s.fleet,
    SUM(s.ac_power_mw) AS total_ac_power_mw,
    AVG(s.ac_power_mw) AS avg_ac_power_mw,
    COUNT(*) AS readings_count,
    MAX(s.performance_ratio) AS max_performance_ratio,
    AVG(s.availability_pct) AS avg_availability_pct,
    NOW() AS updated_at
FROM "de_solar"."silver_silver"."silver_sites" s
GROUP BY 1, 2, 3
ORDER BY date DESC, site_id
  );
  