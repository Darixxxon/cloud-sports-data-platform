# Databricks notebook source
# MAGIC %md
# MAGIC # 02: Silver -> Gold
# MAGIC Łączenie aktywności ze sprzętem oraz budowa miesięcznych agregacji analitycznych.

# COMMAND ----------

from pyspark.sql import functions as F

df_act = spark.table("workspace.sports_data.silver_activities")
df_gear = spark.table("workspace.sports_data.silver_gear")

# COMMAND ----------

df_gear_dim = df_gear.select(
    F.col("gear_id"),
    F.col("gear_type"),
    F.col("name").alias("gear_name"),
    F.col("is_primary").alias("is_gear_primary"),
    F.col("is_retired").alias("is_gear_retired"),
    F.col("distance_km").alias("gear_total_distance_km"),
)

df_gold_enriched = (
    df_act.join(df_gear_dim, on="gear_id", how="left")
    .withColumn("_gold_updated_at", F.current_timestamp())
)

(
    df_gold_enriched.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.sports_data.gold_activities_enriched")
)

display(df_gold_enriched.limit(5))

# COMMAND ----------

df_gold_monthly = (
    df_gold_enriched
    .groupBy("year", "month", "sport_type")
    .agg(
        F.count("activity_id").alias("total_activities"),
        F.round(F.sum("distance_km"), 2).alias("total_distance_km"),
        F.round(F.sum("moving_time_min") / 60, 2).alias("total_moving_time_h"),
        F.round(F.avg("avg_speed_kmh"), 2).alias("avg_speed_kmh"),
        F.round(F.avg("pace_min_per_km"), 2).alias("avg_pace_min_per_km"),
    )
    .orderBy(F.desc("year"), F.desc("month"), F.desc("total_distance_km"))
)

# COMMAND ----------


(
    df_gold_monthly.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.sports_data.gold_monthly_summary")
)

# COMMAND ----------


display(df_gold_monthly.limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   sport_type,
# MAGIC   SUM(total_activities) AS activities,
# MAGIC   ROUND(SUM(total_distance_km), 1) AS total_km,
# MAGIC   ROUND(SUM(total_moving_time_h), 1) AS total_hours
# MAGIC FROM workspace.sports_data.gold_monthly_summary
# MAGIC GROUP BY sport_type
# MAGIC ORDER BY total_km DESC;