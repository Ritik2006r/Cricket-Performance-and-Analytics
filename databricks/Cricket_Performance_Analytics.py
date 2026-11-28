# Databricks notebook source
# Cricket Performance and Analytics — Cricsheet IPL JSON ETL
# Update these two paths to match your Unity Catalog Volume.
RAW_BASE = "/Volumes/workspace/default/aacp_volume/raw/ipl_json"
OUTPUT_BASE = "/Volumes/workspace/default/aacp_volume/powerbi"

# COMMAND ----------
import json
import os
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------
# Read JSON files from the Volume using the driver filesystem.
# For a very large archive, replace this driver-side parser with a distributed
# Spark JSON ingestion strategy.
json_files = []
for root, dirs, files in os.walk(RAW_BASE):
    for filename in files:
        if filename.lower().endswith(".json"):
            json_files.append(os.path.join(root, filename))

if not json_files:
    raise ValueError(f"No .json files found under {RAW_BASE}. Upload Cricsheet IPL JSON files first.")

# COMMAND ----------
rows = []
match_rows = []

for file_path in json_files:
    with open(file_path, "r", encoding="utf-8") as handle:
        match = json.load(handle)

    info = match.get("info", {})
    dates = info.get("dates", [])
    match_id = os.path.splitext(os.path.basename(file_path))[0]
    match_rows.append({
        "match_id": match_id,
        "season": str(info.get("season", "")),
        "match_date": str(dates[0]) if dates else None,
        "venue": info.get("venue"),
        "city": info.get("city"),
        "team_type": info.get("team_type"),
        "winner": (info.get("outcome") or {}).get("winner"),
        "toss_winner": (info.get("toss") or {}).get("winner"),
        "toss_decision": (info.get("toss") or {}).get("decision"),
    })

    for innings_no, innings in enumerate(match.get("innings", []), start=1):
        batting_team = innings.get("team")
        for over_obj in innings.get("overs", []):
            over_number = over_obj.get("over")
            for ball_number, delivery in enumerate(over_obj.get("deliveries", []), start=1):
                extras_map = delivery.get("extras", {}) or {}
                wickets = delivery.get("wickets", []) or []
                batter_runs = int((delivery.get("runs") or {}).get("batter", 0))
                extras_runs = int((delivery.get("runs") or {}).get("extras", 0))
                total_runs = int((delivery.get("runs") or {}).get("total", batter_runs + extras_runs))
                rows.append({
                    "match_id": match_id,
                    "season": str(info.get("season", "")),
                    "innings": innings_no,
                    "batting_team": batting_team,
                    "bowling_team": next((t for t in info.get("teams", []) if t != batting_team), None),
                    "over": int(over_number) + 1,
                    "ball_in_over": ball_number,
                    "batter": delivery.get("batter"),
                    "bowler": delivery.get("bowler"),
                    "non_striker": delivery.get("non_striker"),
                    "batter_runs": batter_runs,
                    "extras": extras_runs,
                    "total_runs": total_runs,
                    "wide": int(extras_map.get("wides", 0)),
                    "noball": int(extras_map.get("noballs", 0)),
                    "is_wicket": len(wickets) > 0,
                    "dismissal_kind": wickets[0].get("kind") if wickets else None,
                    "player_dismissed": wickets[0].get("player_out") if wickets else None,
                })

# COMMAND ----------
delivery_schema = T.StructType([
    T.StructField("match_id", T.StringType()),
    T.StructField("season", T.StringType()),
    T.StructField("innings", T.IntegerType()),
    T.StructField("batting_team", T.StringType()),
    T.StructField("bowling_team", T.StringType()),
    T.StructField("over", T.IntegerType()),
    T.StructField("ball_in_over", T.IntegerType()),
    T.StructField("batter", T.StringType()),
    T.StructField("bowler", T.StringType()),
    T.StructField("non_striker", T.StringType()),
    T.StructField("batter_runs", T.IntegerType()),
    T.StructField("extras", T.IntegerType()),
    T.StructField("total_runs", T.IntegerType()),
    T.StructField("wide", T.IntegerType()),
    T.StructField("noball", T.IntegerType()),
    T.StructField("is_wicket", T.BooleanType()),
    T.StructField("dismissal_kind", T.StringType()),
    T.StructField("player_dismissed", T.StringType()),
])
match_schema = T.StructType([
    T.StructField("match_id", T.StringType()),
    T.StructField("season", T.StringType()),
    T.StructField("match_date", T.StringType()),
    T.StructField("venue", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("team_type", T.StringType()),
    T.StructField("winner", T.StringType()),
    T.StructField("toss_winner", T.StringType()),
    T.StructField("toss_decision", T.StringType()),
])

deliveries = spark.createDataFrame(rows, schema=delivery_schema)
matches = spark.createDataFrame(match_rows, schema=match_schema)

# COMMAND ----------
# BRONZE: preserve parsed source records.
deliveries.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_bronze_deliveries")
matches.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_bronze_matches")

# COMMAND ----------
# SILVER: clean, enrich and derive legal balls / boundary flags.
silver = (
    deliveries
    .dropna(subset=["match_id", "batter", "bowler", "batting_team"])
    .withColumn("is_legal_ball", ((F.col("wide") == 0) & (F.col("noball") == 0)).cast("int"))
    .withColumn("is_four", (F.col("batter_runs") == 4).cast("int"))
    .withColumn("is_six", (F.col("batter_runs") == 6).cast("int"))
    .withColumn("is_batter_dismissal", (F.col("is_wicket") & (F.col("dismissal_kind") != "run out")).cast("int"))
)
silver.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_silver_deliveries")

# COMMAND ----------
# GOLD: batter performance.
batter_stats = silver.groupBy("batter").agg(
    F.sum("batter_runs").alias("runs"),
    F.countDistinct("match_id").alias("matches"),
    F.sum("is_legal_ball").alias("balls_faced"),
    F.sum("is_four").alias("fours"),
    F.sum("is_six").alias("sixes"),
    F.sum("is_batter_dismissal").alias("dismissals")
).withColumn(
    "strike_rate",
    F.when(F.col("balls_faced") > 0, F.round(F.col("runs") * 100 / F.col("balls_faced"), 2))
).orderBy(F.desc("runs"))

# GOLD: bowling performance. Wides and no-balls are excluded from legal balls.
bowler_stats = silver.groupBy("bowler").agg(
    F.sum("total_runs").alias("runs_conceded"),
    F.sum("is_legal_ball").alias("legal_balls"),
    F.sum("is_batter_dismissal").alias("wickets"),
    F.countDistinct("match_id").alias("matches")
).withColumn(
    "overs",
    F.round(F.col("legal_balls") / 6, 2)
).withColumn(
    "economy",
    F.when(F.col("legal_balls") > 0, F.round(F.col("runs_conceded") * 6 / F.col("legal_balls"), 2))
).orderBy(F.desc("wickets"))

# GOLD: team totals and innings-level scores.
team_stats = silver.groupBy("batting_team").agg(
    F.sum("total_runs").alias("runs_scored"),
    F.countDistinct("match_id").alias("matches_batted"),
    F.sum("is_wicket").cast("int").alias("wickets_lost")
).orderBy(F.desc("runs_scored"))

match_results = (
    matches
    .select("match_id", "season", "match_date", "venue", "city", "winner", "toss_winner", "toss_decision")
    .join(
        silver.groupBy("match_id", "batting_team").agg(F.sum("total_runs").alias("team_runs")),
        "match_id",
        "left"
    )
)

# COMMAND ----------
# Persist Gold Delta tables.
batter_stats.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_gold_batter_stats")
bowler_stats.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_gold_bowler_stats")
team_stats.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_gold_team_stats")
match_results.write.format("delta").mode("overwrite").saveAsTable("workspace.default.cricket_gold_match_results")

# COMMAND ----------
# Export CSV folders for Power BI / local Streamlit.
for dataframe, folder in [
    (batter_stats, "batter_stats"),
    (bowler_stats, "bowler_stats"),
    (team_stats, "team_stats"),
    (match_results, "match_results"),
]:
    (dataframe.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(f"{OUTPUT_BASE}/{folder}"))

print("ETL completed. Bronze, Silver and Gold Delta tables are ready.")
print(f"Gold CSV exports saved under: {OUTPUT_BASE}")
