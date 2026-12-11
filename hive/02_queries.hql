-- Stage 4: HiveQL queries Q4–Q6 (Q1–Q3 are in Spark SQL, pipeline/stage4_spark_sql.py)
USE aqi;

-- Q4  -> Question 3: Which pollutants drive severe air?
-- Share of each dominant pollutant among "Very Poor" and "Severe" hours.
SELECT dominant_pollutant,
       COUNT(*) AS hazardous_hours,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_hazardous_hours,
       ROUND(AVG(dominant_ratio), 2) AS avg_times_safe_limit
FROM station_hour
WHERE aqi_category IN ('Very Poor', 'Severe') AND dominant_pollutant IS NOT NULL
GROUP BY dominant_pollutant
ORDER BY hazardous_hours DESC;

-- Q5  -> Question 3: How different are pollutant levels on hazardous vs good hours?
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

-- Q6  -> Question 4 (bonus): Did the 2020 lockdown change air quality?
-- Same calendar window (25 Mar – 31 May) in 2019 vs 2020, per city.
SELECT city,
       ROUND(AVG(CASE WHEN year = 2019 THEN aqi END), 1) AS aqi_2019,
       ROUND(AVG(CASE WHEN year = 2020 THEN aqi END), 1) AS aqi_2020_lockdown,
       ROUND(100 * (AVG(CASE WHEN year = 2020 THEN aqi END) /
                    AVG(CASE WHEN year = 2019 THEN aqi END) - 1), 1) AS pct_change
FROM city_daily
WHERE year IN (2019, 2020)
  AND (month = 4 OR month = 5 OR (month = 3 AND DAY(`date`) >= 25))
GROUP BY city
HAVING COUNT(CASE WHEN year = 2019 THEN 1 END) > 30
   AND COUNT(CASE WHEN year = 2020 THEN 1 END) > 30
ORDER BY pct_change;
