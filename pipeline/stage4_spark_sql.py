# %% [markdown]
# # Stage 4 — Spark SQL queries (Q1–Q3)
# Q4–Q6 run in HiveQL on the same Curated/Analytical data (`hive/02_queries.hql`).
#
# | Query | Engine | Answers |
# |---|---|---|
# | Q1 | Spark SQL | Question 1: most hazardous cities |
# | Q2 | Spark SQL | Question 1: most hazardous seasons per city |
# | Q3 | Spark SQL | Question 2: worst hour of the day per city |
# | Q4 | HiveQL | Question 3: pollutants driving hazardous hours |
# | Q5 | HiveQL | Question 3: pollutant levels, hazardous vs good hours |
# | Q6 | HiveQL | Question 4: 2020 lockdown vs 2019 |

# %%
import sys
sys.path.insert(0, "/home/jovyan/work/pipeline")
from common import CURATED, ANALYTICAL, spark_session, save_evidence

spark = spark_session("stage4-spark-sql")
spark.read.parquet(f"{CURATED}/station_hour").createOrReplaceTempView("station_hour")
spark.read.parquet(f"{ANALYTICAL}/city_daily").createOrReplaceTempView("city_daily")
out = []


def run(title, sql):
    df = spark.sql(sql)
    text = df._jdf.showString(25, 0, False)
    print(title); print(text)
    out.append(f"{title}\n{sql.strip()}\n\n{text}\n")
    return df


# %% [markdown]
# ## Q1 → Question 1: Which cities have the most hazardous air?
# Average daily AQI and the share of days rated "Very Poor" or "Severe"
# (cities with at least one year of daily data).

# %%
run("Q1: Most hazardous cities", """
SELECT city,
       COUNT(*)                                   AS days,
       ROUND(AVG(aqi), 1)                         AS avg_aqi,
       ROUND(100 * AVG(CASE WHEN aqi_category IN ('Very Poor','Severe') THEN 1 ELSE 0 END), 1)
                                                  AS pct_hazardous_days,
       ROUND(AVG(pm2_5), 1)                       AS avg_pm2_5
FROM city_daily
WHERE aqi IS NOT NULL
GROUP BY city
HAVING COUNT(*) >= 365
ORDER BY avg_aqi DESC
LIMIT 10
""")

# %% [markdown]
# ## Q2 → Question 1: Which seasons are worst in each city?
# Average AQI per season, pivoted, for the 10 most polluted cities.

# %%
run("Q2: Average AQI by season (top 10 cities)", """
WITH top_cities AS (
  SELECT city, AVG(aqi) AS avg_aqi FROM city_daily WHERE aqi IS NOT NULL
  GROUP BY city HAVING COUNT(*) >= 365 ORDER BY avg_aqi DESC LIMIT 10)
SELECT * FROM (
  SELECT d.city, d.season, d.aqi FROM city_daily d JOIN top_cities t ON d.city = t.city
) PIVOT (ROUND(AVG(aqi), 0) FOR season IN ('Winter', 'Summer', 'Monsoon', 'Post-Monsoon'))
ORDER BY Winter DESC
""")

# %% [markdown]
# ## Q3 → Question 2: At what hour of the day is PM2.5 worst?
# A window function ranks the 24 hours within each city; we keep the worst
# and best hour and how much higher the peak is.

# %%
run("Q3: Worst and best hour of the day for PM2.5", """
WITH hourly AS (
  SELECT city, hour, AVG(pm2_5) AS pm25, COUNT(*) AS n
  FROM station_hour WHERE pm2_5 IS NOT NULL GROUP BY city, hour),
ranked AS (
  SELECT *, RANK() OVER (PARTITION BY city ORDER BY pm25 DESC) AS worst_rank,
            RANK() OVER (PARTITION BY city ORDER BY pm25 ASC)  AS best_rank
  FROM hourly WHERE n >= 500)
SELECT w.city,
       w.hour AS worst_hour, ROUND(w.pm25, 1) AS worst_pm25,
       b.hour AS best_hour,  ROUND(b.pm25, 1) AS best_pm25,
       ROUND(w.pm25 / b.pm25, 2) AS peak_to_low_ratio
FROM ranked w JOIN ranked b ON w.city = b.city
WHERE w.worst_rank = 1 AND b.best_rank = 1
ORDER BY worst_pm25 DESC
LIMIT 15
""")

# %%
save_evidence("stage4_spark_sql_queries.txt", "\n".join(out))
