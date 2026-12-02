-- Spatial investigation context. Dates are deliberately NOT joined by clock hour.
-- Inputs: one latest revision per closure_key and one historical physical section.
WITH candidates AS (
    SELECT c.closure_key,c.freeway,c.direction,c.begin_name,c.end_name,
           c.status,c.work,c.start_epoch,c.end_epoch,c.fetched_epoch,
           c.latitude AS closure_latitude,c.longitude AS closure_longitude,
           s.section_id,s.station_id,s.Name,s.Latitude,s.Longitude,
           s.eligible_days,s.congested_days,s.recurrence,s.mean_episode_min,
           2*3958.7613*asin(sqrt(least(1.0,
             pow(sin(radians(s.Latitude-c.latitude)/2),2)+
             cos(radians(c.latitude))*cos(radians(s.Latitude))*
             pow(sin(radians(s.Longitude-c.longitude)/2),2)))) AS distance_miles
    FROM closures c JOIN sections s ON c.freeway=s.Fwy AND c.direction=s.Dir
    WHERE c.facility='Mainline' AND c.status NOT IN ('cancelled','ended')
      AND c.coordinates_valid AND c.latitude IS NOT NULL AND c.longitude IS NOT NULL
      AND s.Latitude IS NOT NULL AND s.Longitude IS NOT NULL
)
SELECT * FROM candidates WHERE distance_miles <= $radius_miles
ORDER BY recurrence DESC NULLS LAST,mean_episode_min DESC NULLS LAST,
         closure_key,section_id
