-- Episode keys, durations and passages must first pass verify_episodes.sql.
-- Reaggregate the checked episode records to daily and section measures.
WITH episode_day AS (
  SELECT station_version_id,date,count(*) AS episodes,
         sum(duration_min) AS minutes,max(duration_min) AS longest,
         sum(flow_sum) AS flow
  FROM episode_records GROUP BY 1,2
), daily_mismatches AS (
  SELECT d.station_version_id,d.date
  FROM station_days d LEFT JOIN episode_day e USING(station_version_id,date)
  WHERE d.episodes<>coalesce(e.episodes,0)
     OR d.episode_minutes<>coalesce(e.minutes,0)
     OR d.longest_episode_min<>coalesce(e.longest,0)
     OR abs(d.congested_flow-coalesce(e.flow,0))>0.000001
), section_expected AS (
  SELECT section_id,sum(episodes) AS total_episodes,
         avg(episodes) AS mean_episode_count,
         avg(congested_flow) AS mean_congested_flow
  FROM station_days WHERE eligible GROUP BY section_id
), section_mismatches AS (
  SELECT r.section_id FROM section_rankings r
  LEFT JOIN section_expected e USING(section_id)
  WHERE e.section_id IS NULL OR r.total_episodes<>e.total_episodes
     OR abs(r.mean_episode_count-e.mean_episode_count)>0.00000001
     OR abs(r.mean_congested_flow-e.mean_congested_flow)>0.00000001
)
SELECT (SELECT count(*) FROM daily_mismatches) AS daily_metric_mismatches,
       (SELECT count(*) FROM section_mismatches) AS section_metric_mismatches;
