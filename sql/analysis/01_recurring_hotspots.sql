-- Full-calendar eligibility, named physical locations, and a deterministic ranking.
WITH measures AS (
 SELECT section_id, count(*) AS eligible_days,
 count(*) FILTER (WHERE episodes>0) AS congested_days,
 avg(episode_minutes) AS mean_episode_min, avg(coverage) AS mean_coverage
 FROM station_days WHERE eligible GROUP BY section_id
 HAVING count(*) >= $required_days
), named AS (
 SELECT *, row_number() OVER (PARTITION BY section_id ORDER BY valid_from DESC) AS version
 FROM metadata
), ranked AS (
 SELECT m.*, n.station_id, n.Name, n.Fwy, n.Dir,
 congested_days::DOUBLE/eligible_days AS recurrence,
 row_number() OVER (ORDER BY congested_days::DOUBLE/eligible_days DESC,
 mean_episode_min DESC,n.station_id,m.section_id) AS priority
 FROM measures m JOIN named n USING(section_id) WHERE version=1
)
SELECT * FROM ranked ORDER BY priority;
