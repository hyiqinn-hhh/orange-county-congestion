-- Independent numeric quality screening and gap-and-island windows.
-- The chosen date is restricted at the file scan; no full-history interval scan.
WITH usable_slow AS (
 SELECT station_version_id,section_id,station_id,date,timestamp_local,flow,
 lag(timestamp_local) OVER (PARTITION BY station_version_id,date ORDER BY timestamp_local) AS previous
 FROM intervals
 WHERE station_id=$station_id AND date=CAST($day AS DATE)
 AND percent_observed BETWEEN $observed AND 100
 AND speed BETWEEN 0 AND 100 AND flow>=0 AND isfinite(flow)
 AND speed < $speed
), starts AS (
 SELECT *,CASE WHEN previous IS NULL OR timestamp_local-previous<>INTERVAL '5 minutes' THEN 1 ELSE 0 END AS boundary
 FROM usable_slow
), islands AS (
 SELECT *,sum(boundary) OVER (PARTITION BY station_version_id,date ORDER BY timestamp_local) AS island
 FROM starts
)
SELECT station_version_id,section_id,station_id,date,min(timestamp_local) AS start,
 max(timestamp_local)+INTERVAL '5 minutes' AS end_exclusive,
 count(*)*5 AS duration_min,sum(flow) AS flow_sum
FROM islands GROUP BY station_version_id,section_id,station_id,date,island
HAVING count(*)*5 >= $minimum_minutes ORDER BY start;
