-- Athena (Trino, engine v3) versions of the 6 analytical queries.
-- Q1-Q3 come from pipeline/stage4_spark_sql.py, Q4-Q6 from hive/02_queries.hql.
-- Database: aqi_lake, workgroup: aqi-workgroup. The same SQL strings are stored as
-- AWS::Athena::NamedQuery resources in aws/infra/01-datalake.yaml (keep them in sync).
-- Port notes: Spark PIVOT -> conditional aggregation (Q2); integer division made explicit
-- with CAST(... AS DOUBLE) (Q4); reserved words "date" and "hour" are double-quoted.

-- Q1: Most hazardous cities
SELECT city,
       COUNT(*) AS days,
       ROUND(AVG(aqi), 1) AS avg_aqi,
       ROUND(100 * AVG(CASE WHEN aqi_category IN ('Very Poor', 'Severe') THEN 1.0 ELSE 0.0 END), 1) AS pct_hazardous_days,
       ROUND(AVG(pm2_5), 1) AS avg_pm2_5
FROM city_daily
WHERE aqi IS NOT NULL
GROUP BY city
HAVING COUNT(*) >= 365
ORDER BY avg_aqi DESC
LIMIT 10;

-- Q2: Average AQI by season (top 10 cities)
WITH top_cities AS (
  SELECT city, AVG(aqi) AS avg_aqi
  FROM city_daily
  WHERE aqi IS NOT NULL
  GROUP BY city
  HAVING COUNT(*) >= 365
  ORDER BY avg_aqi DESC
  LIMIT 10)
SELECT d.city,
       ROUND(AVG(CASE WHEN d.season = 'Winter' THEN d.aqi END), 0) AS winter,
       ROUND(AVG(CASE WHEN d.season = 'Summer' THEN d.aqi END), 0) AS summer,
       ROUND(AVG(CASE WHEN d.season = 'Monsoon' THEN d.aqi END), 0) AS monsoon,
       ROUND(AVG(CASE WHEN d.season = 'Post-Monsoon' THEN d.aqi END), 0) AS post_monsoon
FROM city_daily d
JOIN top_cities t ON d.city = t.city
GROUP BY d.city
ORDER BY winter DESC;

-- Q3: Worst and best hour of the day for PM2.5
WITH hourly AS (
  SELECT city, "hour", AVG(pm2_5) AS pm25, COUNT(*) AS n
  FROM station_hour
  WHERE pm2_5 IS NOT NULL
  GROUP BY city, "hour"),
ranked AS (
  SELECT city, "hour", pm25, n,
         RANK() OVER (PARTITION BY city ORDER BY pm25 DESC) AS worst_rank,
         RANK() OVER (PARTITION BY city ORDER BY pm25 ASC) AS best_rank
  FROM hourly
  WHERE n >= 500)
SELECT w.city,
       w."hour" AS worst_hour, ROUND(w.pm25, 1) AS worst_pm25,
       b."hour" AS best_hour, ROUND(b.pm25, 1) AS best_pm25,
       ROUND(w.pm25 / b.pm25, 2) AS peak_to_low_ratio
FROM ranked w
JOIN ranked b ON w.city = b.city
WHERE w.worst_rank = 1 AND b.best_rank = 1
ORDER BY worst_pm25 DESC
LIMIT 15;

-- Q4: Pollutants driving hazardous hours
SELECT dominant_pollutant,
       COUNT(*) AS hazardous_hours,
       ROUND(100 * CAST(COUNT(*) AS DOUBLE) / SUM(COUNT(*)) OVER (), 2) AS pct_of_hazardous_hours,
       ROUND(AVG(dominant_ratio), 2) AS avg_times_safe_limit
FROM station_hour
WHERE aqi_category IN ('Very Poor', 'Severe') AND dominant_pollutant IS NOT NULL
GROUP BY dominant_pollutant
ORDER BY hazardous_hours DESC;

-- Q5: Pollutant levels on hazardous vs good hours
SELECT CASE WHEN aqi_category IN ('Very Poor', 'Severe') THEN 'Hazardous'
            WHEN aqi_category IN ('Good', 'Satisfactory') THEN 'Good/Satisfactory'
            ELSE 'Moderate/Poor' END AS air_class,
       COUNT(*) AS hours,
       ROUND(AVG(pm2_5), 1) AS avg_pm2_5, ROUND(AVG(pm10), 1) AS avg_pm10,
       ROUND(AVG(no2), 1) AS avg_no2, ROUND(AVG(co), 2) AS avg_co,
       ROUND(AVG(so2), 1) AS avg_so2, ROUND(AVG(o3), 1) AS avg_o3
FROM station_hour
WHERE aqi_category IS NOT NULL
GROUP BY CASE WHEN aqi_category IN ('Very Poor', 'Severe') THEN 'Hazardous'
              WHEN aqi_category IN ('Good', 'Satisfactory') THEN 'Good/Satisfactory'
              ELSE 'Moderate/Poor' END
ORDER BY avg_pm2_5 DESC;

-- Q6: 2020 lockdown vs same window in 2019
SELECT city,
       ROUND(AVG(CASE WHEN year = 2019 THEN aqi END), 1) AS aqi_2019,
       ROUND(AVG(CASE WHEN year = 2020 THEN aqi END), 1) AS aqi_2020_lockdown,
       ROUND(100 * (AVG(CASE WHEN year = 2020 THEN aqi END) /
                    AVG(CASE WHEN year = 2019 THEN aqi END) - 1), 1) AS pct_change
FROM city_daily
WHERE year IN (2019, 2020)
  AND (month = 4 OR month = 5 OR (month = 3 AND DAY("date") >= 25))
GROUP BY city
HAVING COUNT(CASE WHEN year = 2019 THEN 1 END) > 30
   AND COUNT(CASE WHEN year = 2020 THEN 1 END) > 30
ORDER BY pct_change;
