# Databricks notebook source
# MAGIC %md
# MAGIC # 03: Gold Training Features (Feature Engineering)
# MAGIC Budowa dziennego szeregu czasowego z obciążeniem treningowym (ATL, CTL, TSB, ACWR)
# MAGIC oraz cechami tygodniowymi pod predykcje i AI Coacha.

# COMMAND ----------

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

df_act = spark.table("workspace.sports_data.gold_activities_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Dzienne obciążenie treningowe (Training Load / Proxy TRIMP)
# MAGIC Jeśli aktywność ma tętno (`avg_heart_rate`), używamy prostego proxy ważonego czasem i tętnem.
# MAGIC W przeciwnym razie bazujemy na czasie trwania (`moving_time_min`).

# COMMAND ----------

df_daily_raw = (
    df_act
    .withColumn(
        "training_load",
        F.when(
            F.col("avg_heart_rate").isNotNull() & (F.col("avg_heart_rate") > 0),
            F.col("moving_time_min") * (F.col("avg_heart_rate") / F.lit(150.0)),
        ).otherwise(F.col("moving_time_min") * F.lit(0.75))
    )
    .groupBy("activity_date")
    .agg(
        F.count("activity_id").alias("daily_activities"),
        F.round(F.sum("distance_km"), 2).alias("daily_distance_km"),
        F.round(F.sum("moving_time_min"), 2).alias("daily_moving_time_min"),
        F.round(F.sum("training_load"), 2).alias("daily_load"),
        F.round(F.avg("avg_heart_rate"), 1).alias("daily_avg_hr"),
        F.round(
            F.avg(
                F.when(
                    F.col("sport_type").isin("Run", "TrailRun", "VirtualRun"),
                    F.col("pace_min_per_km"),
                )
            ),
            2,
        ).alias("daily_run_pace_min_per_km"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Ciągły kalendarz dzienny + ATL (7d), CTL (42d), TSB, ACWR
# MAGIC Używamy Pandasa na zagregowanych danych dziennych (kilkaset–kilka tysięcy wierszy to ułamek sekundy),
# MAGIC bo funkcja `ewm()` w Pandas idealnie odpowiada standardowi ATL/CTL z TrainingPeaks / Stravy.

# COMMAND ----------

pdf = df_daily_raw.orderBy("activity_date").toPandas()
pdf["activity_date"] = pd.to_datetime(pdf["activity_date"])

# Ciągły zakres dat od pierwszego treningu do dzisiaj
full_dates = pd.date_range(
    start=pdf["activity_date"].min(),
    end=max(pdf["activity_date"].max(), pd.Timestamp.today().normalize()),
    freq="D",
)

pdf_full = (
    pd.DataFrame({"activity_date": full_dates})
    .merge(pdf, on="activity_date", how="left")
    .fillna(
        {
            "daily_activities": 0,
            "daily_distance_km": 0.0,
            "daily_moving_time_min": 0.0,
            "daily_load": 0.0,
        }
    )
    .sort_values("activity_date")
    .reset_index(drop=True)
)

# Standardowe stałe czasowe (EWMA) dla Fitness / Fatigue / Form
pdf_full["atl_7d"] = pdf_full["daily_load"].ewm(span=7, adjust=False).mean().round(2)
pdf_full["ctl_42d"] = pdf_full["daily_load"].ewm(span=42, adjust=False).mean().round(2)
pdf_full["tsb_form"] = (pdf_full["ctl_42d"] - pdf_full["atl_7d"]).round(2)

# ACWR: Acute (7d sum) / Chronic (28d avg weekly load)
acute_7d = pdf_full["daily_load"].rolling(window=7, min_periods=1).sum()
chronic_28d_weekly = pdf_full["daily_load"].rolling(window=28, min_periods=1).mean() * 7
pdf_full["acwr"] = np.where(
    chronic_28d_weekly > 0,
    (acute_7d / chronic_28d_weekly).round(2),
    np.nan,
)

# Kilometraż kroczący (7d i 28d)
pdf_full["distance_7d_km"] = pdf_full["daily_distance_km"].rolling(window=7, min_periods=1).sum().round(2)
pdf_full["distance_28d_km"] = pdf_full["daily_distance_km"].rolling(window=28, min_periods=1).sum().round(2)
pdf_full["training_days_7d"] = (pdf_full["daily_activities"] > 0).rolling(window=7, min_periods=1).sum().astype(int)

# Prosta interpretacja statusu gotowości (przyda się od razu pod LLM / dashboard)
def classify_readiness(row) -> str:
    if pd.notna(row["acwr"]) and row["acwr"] > 1.5:
        return "High Injury Risk (Spike)"
    if row["tsb_form"] < -20:
        return "Overreaching / Fatigued"
    if -20 <= row["tsb_form"] < -5:
        return "Productive Training"
    if -5 <= row["tsb_form"] <= 10:
        return "Fresh / Maintenance"
    return "Peak / Detraining"

pdf_full["readiness_status"] = pdf_full.apply(classify_readiness, axis=1)

# Konwersja daty na date (bez godziny) przed zapisem do Sparka
pdf_full["activity_date"] = pdf_full["activity_date"].dt.date

df_features = spark.createDataFrame(pdf_full).withColumn("_features_updated_at", F.current_timestamp())

(
    df_features.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.sports_data.gold_training_features")
)

display(df_features.orderBy(F.desc("activity_date")).limit(14))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   activity_date,
# MAGIC   daily_distance_km,
# MAGIC   daily_load,
# MAGIC   atl_7d,
# MAGIC   ctl_42d,
# MAGIC   tsb_form,
# MAGIC   acwr,
# MAGIC   readiness_status
# MAGIC FROM workspace.sports_data.gold_training_features
# MAGIC ORDER BY activity_date DESC
# MAGIC LIMIT 14;