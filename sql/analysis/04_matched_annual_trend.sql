-- Same physical locations must qualify in every calendar year.
WITH annual AS (
 SELECT section_id,year(date)::INTEGER AS year,count(*) AS eligible_days,
 avg(episode_minutes) AS mean_episode_min,
 avg(CASE WHEN episodes>0 THEN 1.0 ELSE 0.0 END) AS recurrence
 FROM station_days WHERE eligible GROUP BY section_id,year(date)
), qualified AS (
 SELECT a.* FROM annual a JOIN expected_years y USING(year)
 WHERE a.eligible_days >= ceil(y.expected_days*$period_coverage)
), cohort AS (
 SELECT section_id FROM qualified GROUP BY section_id
 HAVING count(*)=(SELECT count(*) FROM expected_years)
), summary AS (
 SELECT year,count(*) AS sections,sum(eligible_days) AS eligible_section_days,
 avg(mean_episode_min) AS mean_episode_min,avg(recurrence) AS mean_recurrence
 FROM qualified JOIN cohort USING(section_id) GROUP BY year
)
SELECT *,mean_episode_min/first_value(mean_episode_min) OVER (ORDER BY year)-1 AS change_from_first_year
FROM summary ORDER BY year;
