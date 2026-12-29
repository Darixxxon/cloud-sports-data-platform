# Databricks notebook source
# MAGIC %md
# MAGIC # 01: Bronze -> Silver
# MAGIC Czyszczenie surowych danych ze Stravy, wyliczenie jednostek analitycznych i zapis do tabel Delta Lake.

# COMMAND ----------

from pyspark.sql import functions as F

activities_path = "/Volumes/workspace/sports_data/raw_strava/strava_activities.parquet"
gear_path = "/Volumes/workspace/sports_data/raw_strava/strava_gear.parquet"

df_activities_raw = spark.read.parquet(activities_path)
df_gear_raw = spark.read.parquet(gear_path)

print(f"Liczba aktywności (raw): {df_activities_raw.count()}")
print(f"Liczba sprzętu (raw): {df_gear_raw.count()}")

# COMMAND ----------

df_activities_silver = (
    df_activities_raw
    .dropDuplicates(["activity_id"])
    .withColumn("activity_date", F.to_date("start_date"))
    .withColumn("year", F.year("start_date"))
    .withColumn("month", F.month("start_date"))
    .withColumn("day_of_week", F.date_format("start_date", "E"))
    .withColumn("distance_km", F.round(F.col("distance_m") / 1000, 2))
    .withColumn("moving_time_min", F.round(F.col("moving_time_s") / 60, 2))
    .withColumn("avg_speed_kmh", F.round(F.col("avg_speed_ms") * 3.6, 2))
    .withColumn(
        "pace_min_per_km",
        F.when(
            (F.col("distance_m") > 0) & (F.col("sport_type").isin("Run", "TrailRun")),
            F.round((F.col("moving_time_s") / 60) / (F.col("distance_m") / 1000), 2),
        ).otherwise(None),
    )
    .withColumn(
        "pace_min_per_100m",
        F.when(
            (F.col("distance_m") > 0) & (F.col("sport_type").isin("Swim")),
            F.round((F.col("moving_time_s") / 60) / (F.col("distance_m") / 100), 2),
        ).otherwise(None),
    )
    .withColumn("_processed_at", F.current_timestamp())
)

display(df_activities_silver.limit(5))


# COMMAND ----------

df_gear_silver = (
    df_gear_raw
    .dropDuplicates(["gear_id"])
    .withColumn("distance_km", F.round(F.col("distance_m") / 1000, 2))
    .withColumn("_processed_at", F.current_timestamp())
)

# COMMAND ----------

(
    df_activities_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.sports_data.silver_activities")
)

(
    df_gear_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.sports_data.silver_gear")
)

print("Zapisano tabele Delta: silver_activities i silver_gear")