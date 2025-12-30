# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "aaaaaaaa-bbbb-3333-eeee-666666666666",
# META       "default_lakehouse_name": "Strava_Lakehouse",
# META       "default_lakehouse_workspace_id": "aaaaaaaa-bbbb-3333-eeee-666666666666",
# META       "known_lakehouses": [
# META         {
# META           "id": "aaaaaaaa-bbbb-3333-eeee-666666666666
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# 🧱 Fact Table: fact_strava_activities
# - Grain: One row per activity (id)
# - Keys:
# - athlete_id → dim_strava_athlete
# - gear_id → dim_strava_gear
# - map_id → dim_strava_map
# - device_name → dim_strava_device
# - date_key → dim_date
# - time_key → dim_time
# - location_id → dim_strava_location
# - Measures:
# - Distance, moving/elapsed time, elevation gain
# - Speed, pace, cadence
# - Heart rate, power, watts, kilojoules
# - Indoor/outdoor flag
# - Engagement (kudos, PRs, photo count, etc.)
#
# 🧱 Dimension Tables
# Athlete Dimension (dim_strava_athlete)
# - athlete_id (PK)
# - athlete_name (Rob, Traci)
# - athlete_state
# Gear Dimension (dim_strava_gear)
# - gear_id (PK)
# - name, brand_name, model_name
# - distance (lifetime mileage)
# - primary (bool)
# Map Dimension (dim_strava_map)
# - map_id (PK)
# - summary_polyline
# - resource_state
# Device Dimension (dim_strava_device)
# - device_name (PK)
# Date Dimension (dim_date)
# - date_key (YYYYMMDD, PK)
# - date, year, quarter, month, week_of_year, day_of_week, day_name
# - Flags: is_weekend, is_holiday
# Time Dimension (dim_time)
# - time_key (HHMM, PK)
# - hour, minute, part_of_day
# Location Dimension (dim_strava_location)
# - location_id (PK)
# - city, state, country, country_code, region, timezone
#
#


# MARKDOWN ********************

#                 dim_date
#                    |
#                    |
# dim_athlete --- fact_strava_activities --- dim_gear
#                    |
#                    |
#               dim_sport (sport_type)
#                    |
#                    |
#               dim_map
#                    |
#                    |
#               dim_device
#                    |
#                    |
#               dim_time
#                    |
#                    |
#            dim_strava_location

# CELL ********************

# first run if table doesnt exist
#  from delta.tables import DeltaTable
#  from pyspark.sql.functions import col
#
#  # Build the source DataFrame from Silver
#  source_df = spark.table("silver_strava_activities").select(
#      "id","athlete_id","gear_id","map_id","name",
#      "distance","moving_time","elapsed_time","total_elevation_gain",
#      "type","sport_type","start_date","start_date_local","timezone","utc_offset",
#      "average_speed","max_speed","average_cadence","average_heartrate","max_heartrate",
#      "average_watts","max_watts","weighted_average_watts","kilojoules",
#      "trainer","commute","manual","private","visibility","flagged",
#      "achievement_count","kudos_count","comment_count","athlete_count","photo_count",
#      "pr_count","total_photo_count","average_temp","elev_high","elev_low",
#      "upload_id","external_id","device_name","page","ingested_at","athlete_state","device_watts",
#      "has_heartrate","heartrate_opt_out","display_hide_heartrate_option","upload_id_str",
#      "location_state","map_polyline","map_state",
#  )
#
#  target_table = "fact_strava_activities"
#
#  # If the table exists, merge (upsert)
#  if spark.catalog.tableExists(target_table):
#      fact_delta = DeltaTable.forName(spark, target_table)
#
#      fact_delta.alias("t").merge(
#          source_df.alias("s"),
#          "t.id = s.id"
#      ).whenMatchedUpdateAll() \
#       .whenNotMatchedInsertAll() \
#       .execute()
#  else:
#      # First time only: create the table
#      source_df.write.format("delta").saveAsTable(target_table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# Cell 0: Imports and Spark
import datetime as dt
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode, from_json, to_timestamp, lit,
    row_number
)
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    LongType, StringType, DoubleType, IntegerType, BooleanType, TimestampType
)
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()
# Cell 1: Schemas

# Extended activity schema (top-level fields)
activity_schema = StructType([
    StructField("id", LongType(), True),
    StructField("name", StringType(), True),
    StructField("distance", DoubleType(), True),
    StructField("moving_time", IntegerType(), True),
    StructField("elapsed_time", IntegerType(), True),
    StructField("total_elevation_gain", DoubleType(), True),
    StructField("type", StringType(), True),
    StructField("sport_type", StringType(), True),
    StructField("workout_type", IntegerType(), True),
    StructField("device_name", StringType(), True),

    StructField("start_date", StringType(), True),
    StructField("start_date_local", StringType(), True),
    StructField("timezone", StringType(), True),
    StructField("utc_offset", DoubleType(), True),

    StructField("location_city", StringType(), True),
    StructField("location_state", StringType(), True),
    StructField("location_country", StringType(), True),

    StructField("achievement_count", IntegerType(), True),
    StructField("kudos_count", IntegerType(), True),
    StructField("comment_count", IntegerType(), True),
    StructField("athlete_count", IntegerType(), True),
    StructField("photo_count", IntegerType(), True),
    StructField("pr_count", IntegerType(), True),
    StructField("total_photo_count", IntegerType(), True),

    StructField("average_speed", DoubleType(), True),
    StructField("max_speed", DoubleType(), True),
    StructField("average_cadence", DoubleType(), True),
    StructField("average_temp", DoubleType(), True),

    StructField("average_watts", DoubleType(), True),
    StructField("max_watts", DoubleType(), True),
    StructField("weighted_average_watts", DoubleType(), True),
    StructField("device_watts", BooleanType(), True),
    StructField("kilojoules", DoubleType(), True),

    StructField("has_heartrate", BooleanType(), True),
    StructField("average_heartrate", DoubleType(), True),
    StructField("max_heartrate", DoubleType(), True),
    StructField("heartrate_opt_out", BooleanType(), True),
    StructField("display_hide_heartrate_option", BooleanType(), True),

    StructField("elev_high", DoubleType(), True),
    StructField("elev_low", DoubleType(), True),

    StructField("upload_id", LongType(), True),
    StructField("upload_id_str", StringType(), True),
    StructField("external_id", StringType(), True),

    StructField("trainer", BooleanType(), True),
    StructField("commute", BooleanType(), True),
    StructField("manual", BooleanType(), True),
    StructField("private", BooleanType(), True),
    StructField("visibility", StringType(), True),
    StructField("flagged", BooleanType(), True),

    StructField("gear_id", StringType(), True),

    # nested JSON kept as strings; expanded separately
    StructField("map", StringType(), True),
    StructField("athlete", StringType(), True)
])

# Nested map schema
map_schema = StructType([
    StructField("id", StringType(), True),
    StructField("summary_polyline", StringType(), True),
    StructField("resource_state", IntegerType(), True),
])

# Nested athlete schema
athlete_schema = StructType([
    StructField("id", LongType(), True),
    StructField("resource_state", IntegerType(), True),
])
# Cell 2: Load Bronze and parse to rows

bronze_df = spark.table("bronze_strava_activities")

# Parse the raw_json (array of activities) and explode to one row per activity
parsed_df = bronze_df.select(
    col("page"),
    col("ingested_at"),
    explode(from_json(col("raw_json"), ArrayType(activity_schema))).alias("activity")
)

# Expand map and athlete objects
expanded_df = parsed_df \
    .withColumn("map_struct", from_json(col("activity.map"), map_schema)) \
    .withColumn("athlete_struct", from_json(col("activity.athlete"), athlete_schema))

# Flatten fields (match your Silver schema plus extended fields)
flat_df = expanded_df.select(
    # ingestion metadata
    col("page"),
    col("ingested_at"),

    # identifiers
    col("activity.id").alias("id"),
    col("athlete_struct.id").alias("athlete_id"),
    col("athlete_struct.resource_state").alias("athlete_state"),
    col("activity.gear_id").alias("gear_id"),

    # core activity
    col("activity.name").alias("name"),
    col("activity.distance").alias("distance"),
    col("activity.moving_time").alias("moving_time"),
    col("activity.elapsed_time").alias("elapsed_time"),
    col("activity.total_elevation_gain").alias("total_elevation_gain"),
    col("activity.type").alias("type"),
    col("activity.sport_type").alias("sport_type"),
    to_timestamp("activity.start_date").alias("start_date"),
    to_timestamp("activity.start_date_local").alias("start_date_local"),
    col("activity.timezone").alias("timezone"),
    col("activity.utc_offset").alias("utc_offset"),

    # engagement and counts
    col("activity.achievement_count").alias("achievement_count"),
    col("activity.kudos_count").alias("kudos_count"),
    col("activity.comment_count").alias("comment_count"),
    col("activity.athlete_count").alias("athlete_count"),
    col("activity.photo_count").alias("photo_count"),
    col("activity.pr_count").alias("pr_count"),
    col("activity.total_photo_count").alias("total_photo_count"),

    # performance metrics
    col("activity.average_speed").alias("average_speed"),
    col("activity.max_speed").alias("max_speed"),
    col("activity.average_cadence").alias("average_cadence"),
    col("activity.average_temp").alias("average_temp"),
    col("activity.average_watts").alias("average_watts"),
    col("activity.max_watts").alias("max_watts"),
    col("activity.weighted_average_watts").alias("weighted_average_watts"),
    col("activity.device_watts").alias("device_watts"),
    col("activity.kilojoules").alias("kilojoules"),

    # heart rate
    col("activity.has_heartrate").alias("has_heartrate"),
    col("activity.average_heartrate").alias("average_heartrate"),
    col("activity.max_heartrate").alias("max_heartrate"),
    col("activity.heartrate_opt_out").alias("heartrate_opt_out"),
    col("activity.display_hide_heartrate_option").alias("display_hide_heartrate_option"),

    # elevation and environment
    col("activity.elev_high").alias("elev_high"),
    col("activity.elev_low").alias("elev_low"),

    # upload/external ids and device
    col("activity.upload_id").alias("upload_id"),
    col("activity.upload_id_str").alias("upload_id_str"),
    col("activity.external_id").alias("external_id"),
    col("activity.device_name").alias("device_name"),

    # flags
    col("activity.trainer").alias("trainer"),
    col("activity.commute").alias("commute"),
    col("activity.manual").alias("manual"),
    col("activity.private").alias("private"),
    col("activity.visibility").alias("visibility"),
    col("activity.flagged").alias("flagged"),

    # location (optional)
    col("activity.location_city").alias("location_city"),
    col("activity.location_state").alias("location_state"),
    col("activity.location_country").alias("location_country"),

    # map
    col("map_struct.id").alias("map_id"),
    col("map_struct.summary_polyline").alias("map_polyline"),
    col("map_struct.resource_state").alias("map_state"),
)
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number
from pyspark.sql.types import LongType, DoubleType, IntegerType
from delta.tables import DeltaTable

# Deduplicate: keep the latest ingested row per activity id (by start_date then ingested_at)
w = Window.partitionBy("id").orderBy(col("start_date").desc(), col("ingested_at").desc())
silver_df = flat_df.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")

# Optional: enforce types for key columns (guards against null coercion)
type_assignments = [
    ("id", LongType()),
    ("athlete_id", LongType()),
    ("distance", DoubleType()),
    ("moving_time", IntegerType()),
    ("elapsed_time", IntegerType()),
    ("total_elevation_gain", DoubleType()),
    ("average_speed", DoubleType()),
    ("max_speed", DoubleType()),
    ("average_cadence", DoubleType()),
    ("average_heartrate", DoubleType()),
    ("max_heartrate", DoubleType()),
]
for c, t in type_assignments:
    silver_df = silver_df.withColumn(c, col(c).cast(t))

target_table = "silver_strava_activities"

# If the table exists, merge (upsert)
if spark.catalog.tableExists(target_table):
    silver_delta = DeltaTable.forName(spark, target_table)

    # Build update mapping (exclude id so it isn't overwritten)
    update_map = {c: f"s.{c}" for c in silver_df.columns if c != "id"}

    silver_delta.alias("t").merge(
        silver_df.alias("s"),
        "t.id = s.id"
    ).whenMatchedUpdate(set=update_map) \
     .whenNotMatchedInsertAll() \
     .execute()
else:
    # First time only: create the table
    silver_df.write.format("delta").saveAsTable(target_table)

print(f"Silver merge complete. Rows processed: {silver_df.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit

def merge_upsert(
    spark,
    source_df: DataFrame,
    target_table: str,
    join_key: str,
    default_values: dict = None
):
    """
    Perform a merge (upsert) into a Delta table where the source
    may not contain all target columns.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    source_df : DataFrame
        Incoming source DataFrame (partial schema).
    target_path : str
        Path to the Delta table.
    join_key : str
        Column name used for matching rows.
    default_values : dict, optional
        Dict of {col_name: default_value} for missing columns.
        If not provided, missing columns will be set to None.
    """

    # Load target Delta table
    target = DeltaTable.forName(spark, target_table)


    # Get target schema
    target_cols = [f.name for f in target.toDF().schema.fields]
    source_cols = source_df.columns

    # Build update set only for overlapping columns
    update_set = {c: col(f"s.{c}") for c in source_cols if c in target_cols}

    # Build insert values for all target columns
    insert_values = {}
    for c in target_cols:
        if c in source_cols:
            insert_values[c] = col(f"s.{c}")
        elif default_values and c in default_values:
            insert_values[c] = lit(default_values[c])
        else:
            insert_values[c] = lit(None)

    # Execute merge
    (
        target.alias("t")
        .merge(
            source_df.alias("s"),
            f"t.{join_key} = s.{join_key}"
        )
        .whenMatchedUpdate(set=update_set)
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql.functions import col

source_df = spark.table("silver_strava_activities")

merge_upsert(
    spark,
    source_df,
    target_table="fact_strava_activities",
    join_key="id",
    default_values={"date_key": 0, "time_key": 0}
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, when, lit,monotonically_increasing_id

# Athlete dimension
dim_athlete = spark.table("silver_strava_activities").select(
    "athlete_id",
    "athlete_state"
).distinct()

# Add friendly names for Rob and Traci
dim_athlete = dim_athlete.withColumn(
    "athlete_name",
    when(col("athlete_id") == 20562195, lit("Rob"))
    .when(col("athlete_id") == 57680610, lit("Traci"))
    .otherwise(lit("Unknown"))
)

dim_athlete.write.mode("overwrite").saveAsTable("dim_strava_athlete")

# Gear dimension (basic, can be enriched via Strava /gear API)
dim_gear = spark.table("silver_strava_activities").select(
    "gear_id"
).distinct()

dim_gear.write.mode("overwrite").saveAsTable("dim_strava_gear")

# Map dimension
dim_map = spark.table("silver_strava_activities").select(
    "map_id",
    "map_polyline",
    "map_state"
).distinct()

dim_map.write.mode("overwrite").saveAsTable("dim_strava_map")

# Device dimension
dim_device = spark.table("silver_strava_activities").select(
    "device_name"
).distinct()

dim_device.write.mode("overwrite").saveAsTable("dim_strava_device")

from pyspark.sql.functions import col

# Build location dimension from Silver
dim_location = spark.table("silver_strava_activities").select(
    col("location_city").alias("city"),
    col("location_state").alias("state"),
    col("location_country").alias("country"),
    col("timezone").alias("timezone")
).distinct()

# Add surrogate key
dim_location = dim_location.withColumn("location_id", monotonically_increasing_id())

dim_location.write.mode("overwrite").saveAsTable("dim_strava_location")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import datetime as dt
from pyspark.sql import Row

# Generate a date range (e.g. 2015–2030)
start_date = dt.date(2015,1,1)
end_date   = dt.date(2030,12,31)

dates = []
cur = start_date
while cur <= end_date:
    dates.append(Row(
        date_key=int(cur.strftime("%Y%m%d")),
        date=cur,
        year=cur.year,
        quarter=(cur.month-1)//3 + 1,
        month=cur.month,
        day=cur.day,
        week_of_year=cur.isocalendar()[1],
        day_of_week=cur.isoweekday(),
        day_name=cur.strftime("%A"),
        is_weekend=1 if cur.isoweekday() in (6,7) else 0,
        is_festive500=1 if (cur.month == 12 and 24 <= cur.day <= 31) else 0,
        festive500_day_index = (cur.day - 23 if cur.month == 12 and 24 <= cur.day <= 31 else None
)

    ))
    cur += dt.timedelta(days=1)

dim_date = spark.createDataFrame(dates)
dim_date.write.mode("overwrite").option("mergeSchema", "true").saveAsTable("dim_date")

times = []
for h in range(0,24):
    for m in range(0,60):
        times.append(Row(
            time_key=int(f"{h:02d}{m:02d}"),
            hour=h,
            minute=m,
            part_of_day=("Morning" if 5<=h<12 else
                         "Afternoon" if 12<=h<17 else
                         "Evening" if 17<=h<22 else
                         "Night")
        ))

dim_time = spark.createDataFrame(times)
dim_time.write.mode("overwrite").option("mergeSchema", "true").saveAsTable("dim_time")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, date_format

silver = spark.table("silver_strava_activities")

# Derive surrogate keys for date and time
fact = silver.withColumn("date_key", date_format(col("start_date"), "yyyyMMdd").cast("int")) \
             .withColumn("time_key", date_format(col("start_date_local"), "HHmm").cast("int"))

# Join to location dimension

dim_location = dim_location.withColumnRenamed("timezone", "location_timezone")

fact = fact.join(
    dim_location.select("location_id","city","country"),
    (fact.location_city == dim_location.city) &
    (fact.location_country == dim_location.country),
    "left"
).drop("location_city","location_country")  # drop raw text fields

fact.write.option("mergeSchema", "true").mode("overwrite").saveAsTable("fact_strava_activities")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
