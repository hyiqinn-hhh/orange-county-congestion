-- Fifteen-minute episode duration is respected; isolated slow intervals do not count.
-- Eligible zero-episode days contribute to every hour's denominator.
WITH denominator AS (
 SELECT section_id,count(*) AS eligible_days FROM station_days
 WHERE eligible AND section_id=$section_id GROUP BY section_id
), bins AS (
 SELECT e.section_id,unnest(generate_series(CAST(e.start AS TIMESTAMP),
 CAST(e.end_exclusive AS TIMESTAMP)-INTERVAL '5 minutes',INTERVAL '5 minutes')) AS slot
 FROM episodes e JOIN station_days d USING(station_version_id,date)
 WHERE d.eligible AND e.section_id=$section_id
), hourly AS (
 SELECT section_id,extract(hour FROM slot)::INTEGER AS hour,count(*)*5 AS episode_minutes
 FROM bins GROUP BY section_id,hour
)
SELECT d.section_id,h.range AS hour,d.eligible_days,
 coalesce(m.episode_minutes,0) AS total_episode_minutes,
 coalesce(m.episode_minutes,0)::DOUBLE/d.eligible_days AS minutes_per_eligible_day
FROM denominator d CROSS JOIN range(24) h
LEFT JOIN hourly m ON m.section_id=d.section_id AND m.hour=h.range ORDER BY hour;
