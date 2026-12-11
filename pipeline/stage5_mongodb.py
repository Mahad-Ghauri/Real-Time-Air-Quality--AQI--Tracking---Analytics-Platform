# %% [markdown]
# # Stage 5 — NoSQL storage and querying (MongoDB)
#
# **Why MongoDB (document store) fits this data.** Each monitoring station
# measures a *different* subset of the 12 pollutants and operates over a
# different period, so a fixed relational schema would be mostly nulls. A
# document holds only the pollutants a station actually reports, and related
# data that is always read together (a station's averages, its 24-hour profile
# and its ML cluster) nests inside one document instead of needing joins. Alerts
# and stream metrics arrive as small, schema-flexible JSON events, which is
# MongoDB's native format. Our data has no rich relationships between entities
# (stations do not link to each other), so a graph database such as Neo4j would
# add nothing here.
#
# Collections:
# | Collection | Content | Replaces in AWS diagram |
# |---|---|---|
# | `city_daily` | one document per city per day | Analytical zone serving layer |
# | `stations` | station profile + nested hourly profile (+ cluster from Stage 6) | — |
# | `alerts` | hazardous readings from the stream (Stage 7) | SNS notifications |
# | `stream_metrics` | per-batch stream statistics (Stage 7) | CloudWatch |
# | `predictions` | next-day AQI forecasts (Stage 6) | — |

# %%
import sys, json
sys.path.insert(0, "/home/jovyan/work/pipeline")
from datetime import datetime, date
from pymongo import MongoClient, ASCENDING, DESCENDING
from pyspark.sql import functions as F
from common import CURATED, ANALYTICAL, MONGO_URI, MONGO_DB, spark_session, save_evidence

spark = spark_session("stage5-mongodb")
db = MongoClient(MONGO_URI)[MONGO_DB]


def to_mongo(row: dict) -> dict:
    """Drop nulls (documents keep only measured fields) and convert dates."""
    out = {}
    for k, v in row.items():
        if v is None:
            continue
        out[k] = datetime(v.year, v.month, v.day) if isinstance(v, date) and not isinstance(v, datetime) else v
    return out


# %% [markdown]
# ## Load `city_daily`

# %%
city_daily = spark.read.parquet(f"{ANALYTICAL}/city_daily")
docs = [to_mongo(r.asDict()) for r in city_daily.toLocalIterator()]
db.city_daily.drop()
db.city_daily.insert_many(docs)
db.city_daily.create_index([("city", ASCENDING), ("date", ASCENDING)], unique=True)
db.city_daily.create_index([("aqi", DESCENDING)])
print("city_daily documents:", db.city_daily.count_documents({}))

# %% [markdown]
# ## Load `stations` with nested pollutant averages and 24-hour profile

# %%
profile = spark.read.parquet(f"{ANALYTICAL}/station_profile")
hourly = (spark.read.parquet(f"{CURATED}/station_hour")
          .groupBy("station_id", "hour")
          .agg(F.round(F.avg("pm2_5"), 1).alias("pm2_5"), F.round(F.avg("aqi"), 1).alias("aqi"))
          .groupBy("station_id")
          .agg(F.sort_array(F.collect_list(F.struct("hour", "pm2_5", "aqi"))).alias("hourly_profile")))

POLS = ["pm2_5", "pm10", "no2", "so2", "co", "o3", "nh3"]
station_docs = []
for r in profile.join(hourly, "station_id", "left").toLocalIterator():
    d = r.asDict(recursive=True)
    doc = to_mongo({k: d[k] for k in d if k not in POLS + ["hourly_profile"]})
    doc["_id"] = doc.pop("station_id")
    doc["pollutants"] = {p: d[p] for p in POLS if d[p] is not None}
    doc["hourly_profile"] = [to_mongo(h) for h in (d["hourly_profile"] or [])]
    station_docs.append(doc)
db.stations.drop()
db.stations.insert_many(station_docs)
db.stations.create_index("city")
print("stations documents:", db.stations.count_documents({}))
print(json.dumps(db.stations.find_one({}, {"hourly_profile": {"$slice": 3}}), default=str, indent=2))

# %% [markdown]
# ## Queries
# ### M1 — Delhi's ten worst winter days (filter + sort + projection)

# %%
results = {}
m1 = list(db.city_daily.find(
    {"city": "Delhi", "season": "Winter", "aqi": {"$gte": 400}},
    {"_id": 0, "date": 1, "aqi": 1, "pm2_5": 1, "aqi_category": 1})
    .sort("aqi", DESCENDING).limit(10))
results["M1 Delhi worst winter days"] = m1
for d in m1: print(d)

# %% [markdown]
# ### M2 — Severe/Very Poor days per city per year (aggregation pipeline)

# %%
m2 = list(db.city_daily.aggregate([
    {"$match": {"aqi_category": {"$in": ["Very Poor", "Severe"]}}},
    {"$group": {"_id": {"city": "$city", "year": "$year"}, "hazardous_days": {"$sum": 1},
                "worst_aqi": {"$max": "$aqi"}}},
    {"$group": {"_id": "$_id.city", "total_hazardous_days": {"$sum": "$hazardous_days"},
                "by_year": {"$push": {"year": "$_id.year", "days": "$hazardous_days"}},
                "worst_aqi": {"$max": "$worst_aqi"}}},
    {"$set": {"by_year": {"$sortArray": {"input": "$by_year", "sortBy": {"year": 1}}}}},
    {"$sort": {"total_hazardous_days": -1}},
    {"$limit": 8},
]))
results["M2 hazardous days per city"] = m2
for d in m2: print(d)

# %% [markdown]
# ### M3 — Stations whose PM2.5 at 9 PM exceeds 150 µg/m³ (query inside a nested array)

# %%
m3 = list(db.stations.aggregate([
    {"$unwind": "$hourly_profile"},
    {"$match": {"hourly_profile.hour": 21, "hourly_profile.pm2_5": {"$gt": 150}}},
    {"$project": {"_id": 1, "city": 1, "pm2_5_at_9pm": "$hourly_profile.pm2_5",
                  "station_avg_pm2_5": "$pollutants.pm2_5"}},
    {"$sort": {"pm2_5_at_9pm": -1}},
]))
results["M3 stations with high 9PM PM2.5"] = m3
for d in m3: print(d)

# %% [markdown]
# ### M4 — Stations that measure NH3 but not SO2 (`$exists` on the flexible schema)

# %%
m4 = db.stations.count_documents({"pollutants.nh3": {"$exists": True},
                                  "pollutants.so2": {"$exists": False}})
results["M4 stations measuring NH3 but not SO2"] = m4
print("Stations measuring NH3 but not SO2:", m4)

# %%
save_evidence("stage5_mongodb_queries.json", json.dumps(results, default=str, indent=2))
