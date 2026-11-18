-- An independent DuckDB gaps-and-islands implementation.
-- Views traffic, station_day and spark_episodes are bound by verify.py.
WITH slow AS (
  SELECT *, lag(timestamp_local) OVER (
    PARTITION BY station_version_id, date ORDER BY timestamp_local
  ) AS previous
  FROM traffic WHERE usable AND speed < $speed_threshold
), starts AS (
  SELECT *, CASE WHEN previous IS NULL OR
    epoch(timestamp_local)-epoch(previous) <> 300 THEN 1 ELSE 0 END AS new_run
  FROM slow
), runs AS (
  SELECT *, sum(new_run) OVER (
    PARTITION BY station_version_id, date ORDER BY timestamp_local
  ) AS run_id FROM starts
)
SELECT station_version_id, date, min(timestamp_local) AS start,
       count(*)*5 AS duration_min, sum(flow) AS flow_sum
FROM runs
GROUP BY station_version_id, date, run_id
HAVING count(*)*5 >= $minimum_episode_minutes
