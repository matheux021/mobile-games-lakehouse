# Databricks notebook source
# MAGIC %md
# MAGIC # Mobile Games Lakehouse Pipeline (Bronze → Silver → Gold)
# MAGIC PySpark + SQL pipeline with data-quality checks. Runs on Databricks (Delta) or locally (Parquet).

# COMMAND ----------
import os
from pyspark.sql import SparkSession, functions as F, Window

spark = SparkSession.builder.appName("mobile-games-lakehouse").getOrCreate()
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ or os.path.exists("/databricks")

# >>> Databricks: upload raw_events.csv to a Volume and set this path <<<
RAW_PATH = ("/Volumes/workspace/default/lakehouse/raw_events.csv"
            if ON_DATABRICKS else "data/raw_events.csv")
LOCAL_OUT = "data/out"

def save(df, name):
    """Delta table on Databricks, Parquet locally."""
    if ON_DATABRICKS:
        df.write.format("delta").mode("overwrite").saveAsTable(name)
    else:
        df.write.mode("overwrite").parquet(f"{LOCAL_OUT}/{name}")

def load(name):
    return spark.table(name) if ON_DATABRICKS else spark.read.parquet(f"{LOCAL_OUT}/{name}")

# COMMAND ----------
# MAGIC %md ## 1. Bronze — raw ingestion (no business rules, keep everything as strings)

# COMMAND ----------
bronze = (spark.read.option("header", True).option("inferSchema", False).csv(RAW_PATH)
          .withColumn("_ingested_at", F.current_timestamp()))
save(bronze, "bronze_events")
print("bronze rows:", bronze.count())

# COMMAND ----------
# MAGIC %md ## 2. Silver — cleaning, typing, deduplication, quarantine of bad records

# COMMAND ----------
b = load("bronze_events")

typed = (b
    .withColumn("player_id", F.when(F.trim("player_id") == "", None).otherwise(F.trim("player_id")))
    .withColumn("event_time", F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"))
    .withColumn("revenue_usd", F.expr("try_cast(revenue_usd AS double)"))
    .withColumn("platform", F.lower(F.trim("platform")))
    .withColumn("country", F.coalesce(F.col("country"), F.lit("UNKNOWN"))))

# Rules that make a record invalid
invalid = (F.col("player_id").isNull()
           | F.col("event_time").isNull()
           | (F.col("revenue_usd") < 0))

quarantine = typed.filter(invalid)
valid = typed.filter(~invalid)

# Deduplicate on event_id (keep the earliest ingested row)
w = Window.partitionBy("event_id").orderBy("_ingested_at")
silver = (valid.withColumn("_rn", F.row_number().over(w))
               .filter("_rn = 1").drop("_rn")
               .withColumn("event_date", F.to_date("event_time")))

save(silver, "silver_events")
save(quarantine, "quarantine_events")
print("silver:", silver.count(), "| quarantined:", quarantine.count())

# COMMAND ----------
# MAGIC %md ## 3. Gold — business-ready aggregates

# COMMAND ----------
s = load("silver_events")

daily_revenue = (s.filter("event_type = 'purchase'")
    .groupBy("event_date", "game", "country")
    .agg(F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"),
         F.count("*").alias("purchases"),
         F.countDistinct("player_id").alias("paying_players")))
save(daily_revenue, "gold_daily_revenue")

dau = (s.groupBy("event_date", "game")
         .agg(F.countDistinct("player_id").alias("daily_active_users")))
save(dau, "gold_daily_active_users")

player_value = (s.groupBy("player_id")
    .agg(F.round(F.sum("revenue_usd"), 2).alias("lifetime_revenue_usd"),
         F.countDistinct("event_date").alias("active_days"),
         F.sum((F.col("event_type") == "level_complete").cast("int")).alias("levels_completed")))
save(player_value, "gold_player_value")

# COMMAND ----------
# MAGIC %md ## 4. Data-quality report

# COMMAND ----------
raw_n = load("bronze_events").count()
silver_n = load("silver_events").count()
quar_n = load("quarantine_events").count()
dup_n = raw_n - silver_n - quar_n   # rows dropped as duplicate event_ids

checks = [
    ("No null player_id in silver", s.filter("player_id IS NULL").count() == 0),
    ("No negative revenue in silver", s.filter("revenue_usd < 0").count() == 0),
    ("event_id unique in silver", s.count() == s.select("event_id").distinct().count()),
    ("platform values normalized", set(r[0] for r in s.select("platform").distinct().collect()) <= {"ios", "android", None}),
    ("Row reconciliation: silver + quarantine <= bronze", silver_n + quar_n <= raw_n),
]
print(f"Bronze rows: {raw_n:,} | Silver: {silver_n:,} | Quarantined: {quar_n:,} | Duplicates removed: {dup_n:,}")
for name, ok in checks:
    print(("PASS  " if ok else "FAIL  ") + name)
assert all(ok for _, ok in checks), "Data quality checks failed"

# COMMAND ----------
# MAGIC %md ## 5. Analysis (SQL)

# COMMAND ----------
load("gold_daily_revenue").createOrReplaceTempView("gold_daily_revenue")
load("gold_player_value").createOrReplaceTempView("gold_player_value")

top_games = spark.sql("""
    SELECT game, ROUND(SUM(revenue_usd), 2) AS total_revenue_usd, SUM(purchases) AS purchases
    FROM gold_daily_revenue GROUP BY game ORDER BY total_revenue_usd DESC""")
top_games.show()

top_countries = spark.sql("""
    SELECT country, ROUND(SUM(revenue_usd), 2) AS total_revenue_usd
    FROM gold_daily_revenue GROUP BY country ORDER BY total_revenue_usd DESC LIMIT 5""")
top_countries.show()

payer_share = spark.sql("""
    SELECT ROUND(100 * AVG(CASE WHEN lifetime_revenue_usd > 0 THEN 1 ELSE 0 END), 1) AS pct_paying_players
    FROM gold_player_value""")
payer_share.show()
