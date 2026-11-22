-- Missing scenario locations remain visible as lost eligibility, not rank zero.
WITH base AS (SELECT * FROM sensitivity WHERE scenario='baseline'),
scenarios AS (SELECT DISTINCT scenario FROM sensitivity), paired AS (
 SELECT s.scenario,b.section_id,b.station_id,b.rank AS baseline_rank,
 c.rank AS scenario_rank,c.rank-b.rank AS rank_change,
 c.recurrence-b.recurrence AS recurrence_change,
 CASE WHEN c.section_id IS NULL THEN 'not eligible' ELSE 'eligible' END AS eligibility
 FROM base b CROSS JOIN scenarios s LEFT JOIN sensitivity c
 ON c.scenario=s.scenario AND c.section_id=b.section_id WHERE b.rank<=10
)
SELECT *,count(*) FILTER(WHERE scenario_rank<=10) OVER(PARTITION BY scenario) AS baseline_top10_retained
FROM paired ORDER BY scenario,baseline_rank;
