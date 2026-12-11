# %% [markdown]
# # Stage 6 — Machine learning with Spark MLlib
#
# **(a) Supervised — regression:** forecast a city's *next-day* average AQI
# from what is known today (recent AQI, pollutant levels, calendar). We do not
# predict today's AQI from today's pollutants, because AQI is calculated from
# them and the model would learn nothing useful.
#
# Split by time, not at random: train on 2015–2018, test on 2019–2020, so the
# model is always evaluated on days after the ones it learned from.
#
# **(b) Unsupervised — K-Means:** group monitoring stations by their pollution
# profile; choose *k* with the silhouette score.

# %%
import sys, json
sys.path.insert(0, "/home/jovyan/work/pipeline")
from pyspark.sql import functions as F, Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler, Imputer
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pymongo import MongoClient
from common import ANALYTICAL, MONGO_URI, MONGO_DB, HDFS, spark_session, save_evidence

spark = spark_session("stage6-mllib")
report = {}

# %% [markdown]
# ## (a) Next-day AQI regression
# ### Feature engineering with window functions

# %%
daily = spark.read.parquet(f"{ANALYTICAL}/city_daily").filter(F.col("aqi").isNotNull())
w = Window.partitionBy("city").orderBy("date")
w7 = w.rowsBetween(-6, 0)

feat = (daily
        .withColumn("label", F.lead("aqi").over(w))                    # tomorrow's AQI
        .withColumn("next_date", F.lead("date").over(w))
        .withColumn("aqi_lag1", F.lag("aqi", 1).over(w))
        .withColumn("aqi_lag2", F.lag("aqi", 2).over(w))
        .withColumn("aqi_avg7", F.avg("aqi").over(w7))
        .withColumn("aqi_std7", F.stddev("aqi").over(w7))
        .withColumn("pm25_avg7", F.avg("pm2_5").over(w7))
        .withColumn("day_of_year", F.dayofyear("date"))
        .withColumn("dow", F.dayofweek("date"))
        # only consecutive days: label must be exactly the next calendar day
        .filter(F.datediff("next_date", "date") == 1)
        .filter(F.col("aqi_lag2").isNotNull()))

numeric = ["aqi", "aqi_lag1", "aqi_lag2", "aqi_avg7", "aqi_std7", "pm2_5", "pm10", "no2",
           "co", "so2", "o3", "pm25_avg7", "month", "day_of_year", "dow"]

train = feat.filter(F.col("year") <= 2018).cache()
test = feat.filter(F.col("year") >= 2019).cache()
report["train_rows"], report["test_rows"] = train.count(), test.count()
print(report)

# %% [markdown]
# ### Pipeline: impute → encode city → assemble → gradient-boosted trees

# %%
imputed = [f"{c}_i" for c in numeric]
pipeline = Pipeline(stages=[
    Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
    StringIndexer(inputCol="city", outputCol="city_idx", handleInvalid="keep"),
    OneHotEncoder(inputCols=["city_idx"], outputCols=["city_ohe"]),
    VectorAssembler(inputCols=imputed + ["city_ohe"], outputCol="features"),
    GBTRegressor(featuresCol="features", labelCol="label", maxIter=60, maxDepth=5, seed=42),
])
model = pipeline.fit(train)
pred = model.transform(test).cache()

# %% [markdown]
# ### Evaluation against a naive baseline ("tomorrow = today")

# %%
def metrics(df, col):
    return {m: round(RegressionEvaluator(labelCol="label", predictionCol=col, metricName=m).evaluate(df), 3)
            for m in ["rmse", "mae", "r2"]}

pred = pred.withColumn("baseline", F.col("aqi"))
report["gbt_test"] = metrics(pred, "prediction")
report["baseline_test"] = metrics(pred, "baseline")
report["gbt_train"] = metrics(model.transform(train), "prediction")
report["rmse_improvement_pct"] = round(
    100 * (1 - report["gbt_test"]["rmse"] / report["baseline_test"]["rmse"]), 1)

gbt = model.stages[-1]
names = imputed + [f"city={c}" for c in model.stages[1].labels]
importances = sorted(zip(names, gbt.featureImportances.toArray()), key=lambda t: -t[1])[:8]
report["top_features"] = [(n.replace("_i", ""), round(float(v), 3)) for n, v in importances]

per_city = (pred.groupBy("city").agg(F.round(F.sqrt(F.avg((F.col("label") - F.col("prediction")) ** 2)), 1).alias("rmse"),
                                     F.round(F.avg("label"), 0).alias("avg_aqi"), F.count("*").alias("days"))
            .orderBy("rmse"))
per_city.show(30, truncate=False)
print(json.dumps(report, indent=2))

# %% [markdown]
# **Interpretation (results of our run, see `evidence/stage6_mllib_report.json`):**
# * **Test RMSE 35.3, MAE 20.8, R² 0.87.** On a typical day the forecast is off by
#   about 21 AQI points. CPCB categories are 50–100 points wide, so most forecasts
#   land in the correct category or the one next to it.
# * **Baseline "tomorrow = today": RMSE 41.7, R² 0.82.** Air quality is persistent,
#   so this baseline is strong. The model cuts RMSE by **15%**, so it adds real
#   information on top of today's value.
# * **Train RMSE 33.7 vs test 35.3:** the small gap shows the model is not
#   overfitting, even though it is tested on later years (2019–2020) that include
#   the unusual 2020 lockdown.
# * **Feature importance:** today's AQI dominates (≈0.57), followed by PM2.5 and
#   the 7-day averages, which matches the persistence seen in the data.

# %% [markdown]
# ### Save the model to HDFS and predictions to MongoDB

# %%
model.write().overwrite().save(f"{HDFS}/aqi/models/next_day_aqi_gbt")
db = MongoClient(MONGO_URI)[MONGO_DB]
db.predictions.drop()
rows = (pred.select("city", F.col("next_date").cast("timestamp").alias("date"),
                    F.round("label", 1).alias("actual_aqi"),
                    F.round("prediction", 1).alias("predicted_aqi"),
                    F.round("baseline", 1).alias("baseline_aqi"))
        .toLocalIterator())
db.predictions.insert_many([r.asDict() for r in rows])
print("predictions stored:", db.predictions.count_documents({}))

# %% [markdown]
# ## (b) K-Means clustering of stations
# Features: average pollutant levels, % hazardous hours and winter/monsoon PM2.5
# ratio. Pollutant levels are log-transformed (a few extreme stations would
# otherwise each form a cluster of one), then all features are standardised so
# no single unit dominates.

# %%
prof = spark.read.parquet(f"{ANALYTICAL}/station_profile").filter(F.col("readings") >= 2000)
kcols = ["pm2_5", "pm10", "no2", "so2", "co", "o3", "pct_hazardous_hours", "winter_monsoon_pm25_ratio"]
log_cols = ["pm2_5", "pm10", "no2", "so2", "co", "o3"]
for c in log_cols:
    prof = prof.withColumn(f"log_{c}", F.log1p(c))
feature_cols = [f"log_{c}" for c in log_cols] + ["pct_hazardous_hours", "winter_monsoon_pm25_ratio"]
kcols_i = [f"{c}_i" for c in feature_cols]
prep = Pipeline(stages=[
    Imputer(inputCols=feature_cols, outputCols=kcols_i, strategy="median"),
    VectorAssembler(inputCols=kcols_i, outputCol="raw_features"),
    StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
]).fit(prof)
X = prep.transform(prof).cache()
report["stations_clustered"] = X.count()

evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
scores = {}
for k in range(2, 9):
    km = KMeans(k=k, seed=42, featuresCol="features").fit(X)
    scores[k] = {"silhouette": round(evaluator.evaluate(km.transform(X)), 3),
                 "wssse": round(km.summary.trainingCost, 1)}
report["kmeans_scores"] = scores
print(json.dumps(scores, indent=2))

# %% [markdown]
# Pick the best silhouette among k = 3–5: k = 2 only splits "polluted vs clean",
# which is too coarse, and with ~100 stations more than 5 groups leaves clusters
# too small to interpret.

# %%
best_k = max(range(3, 6), key=lambda k: scores[k]["silhouette"])
km = KMeans(k=best_k, seed=42, featuresCol="features").fit(X)
clustered = km.transform(X).withColumnRenamed("prediction", "cluster")
report["chosen_k"] = best_k

summary = (clustered.groupBy("cluster")
           .agg(F.count("*").alias("stations"),
                *[F.round(F.avg(c), 1).alias(c) for c in kcols],
                F.concat_ws(", ", F.slice(F.collect_set("city"), 1, 6)).alias("example_cities"))
           .orderBy(F.desc("pct_hazardous_hours")))
summary.show(truncate=False)

# Name clusters by their share of hazardous hours, so the labels match the numbers.
# A cluster of fewer than 3 stations is an anomaly, not a group: label it "Outlier".
rows = summary.collect()
groups = [r["cluster"] for r in rows if r["stations"] >= 3]
labels = ["High risk", "Moderate risk", "Low risk", "Lowest risk", "Minimal risk"]
cluster_names = {c: labels[i] for i, c in enumerate(groups)}
cluster_names.update({r["cluster"]: "Outlier" for r in rows if r["stations"] < 3})
report["cluster_summary"] = [{**r.asDict(), "label": cluster_names[r["cluster"]]} for r in rows]

for r in clustered.select("station_id", "cluster").collect():
    db.stations.update_one({"_id": r["station_id"]},
                           {"$set": {"cluster": int(r["cluster"]), "cluster_label": cluster_names[r["cluster"]]}})

# %% [markdown]
# **Interpretation of the clusters:**
# * Silhouette is best at k = 3 (0.50) within the 3–5 range we allow; scores above
#   0.5 indicate clearly separated groups.
# * **High risk (48 stations):** PM2.5 averages ~107 µg/m³ and a third of all hours
#   are Very Poor or Severe; these are the Indo-Gangetic plain cities (Delhi,
#   Gurugram, Lucknow, Patna, Kolkata).
# * **Moderate risk (61 stations):** PM2.5 ~43 µg/m³ and only ~2.5% hazardous hours;
#   mostly coastal and southern cities (Chennai, Kochi, Visakhapatnam, Mumbai).
# * **Outlier (1 station, Ahmedabad):** average CO of 14.7 mg/m³, about 7× its safe
#   limit. This single station is why Ahmedabad tops the AQI ranking despite
#   moderate PM2.5; clustering surfaced a likely sensor or reporting anomaly.

# %%
save_evidence("stage6_mllib_report.json", json.dumps(report, indent=2, default=str))
print(json.dumps(report, indent=2, default=str))
