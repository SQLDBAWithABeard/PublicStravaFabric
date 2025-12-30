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

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_date = spark.table("dim_date") \
    .withColumnRenamed("year", "date_year") \
    .withColumnRenamed("month", "date_month") \
    .withColumnRenamed("week_of_year", "date_week_of_year")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact = spark.table("fact_strava_activities")
dim_location = spark.table("dim_strava_location") \
    .withColumnRenamed("country", "location_country") \
    .withColumnRenamed("city", "location_city")

dim_athlete = spark.table("dim_strava_athlete")

fact_joined = fact \
    .join(dim_date, fact.date_key == dim_date.date_key, "left") \
    .join(dim_location, fact.location_id == dim_location.location_id, "left") \
    .join(dim_athlete, "athlete_id", "left")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, avg, sum as spark_sum

gold_weekly = fact_joined.groupBy(
    col("athlete_id"),
    col("athlete_name"),
    col("sport_type"),
    col("date_year"),
    col("date_week_of_year"),
    col("location_country"),
    col("location_city")
).agg(
    spark_sum("distance").alias("total_distance"),
    spark_sum("moving_time").alias("total_time"),
    avg("average_speed").alias("avg_speed"),
    avg("average_heartrate").alias("avg_hr"),
    avg("average_watts").alias("avg_power"),
    spark_sum(col("trainer").cast("int")).alias("indoor_sessions"),
    spark_sum((~col("trainer")).cast("int")).alias("outdoor_sessions")
)

gold_weekly.write.option("mergeSchema", "true").mode("overwrite").saveAsTable("gold_strava_weekly_summary")


gold_monthly = fact_joined.groupBy(
    col("athlete_id"),
    col("athlete_name"),
    col("sport_type"),
    col("date_year"),
    col("date_month"),
    col("location_country"),
    col("location_city")
).agg(
    spark_sum("distance").alias("total_distance"),
    spark_sum("moving_time").alias("total_time"),
    avg("average_speed").alias("avg_speed"),
    avg("average_heartrate").alias("avg_hr"),
    avg("average_watts").alias("avg_power"),
    spark_sum(col("trainer").cast("int")).alias("indoor_sessions"),
    spark_sum((~col("trainer")).cast("int")).alias("outdoor_sessions")
)

gold_monthly.write.option("mergeSchema", "true").mode("overwrite").saveAsTable("gold_strava_monthly_summary")

gold_yearly = fact_joined.groupBy(
    col("athlete_id"),
    col("athlete_name"),
    col("sport_type"),
    col("date_year"),
    col("location_country"),
    col("location_city")
).agg(
    spark_sum("distance").alias("total_distance"),
    spark_sum("moving_time").alias("total_time"),
    avg("average_speed").alias("avg_speed"),
    avg("average_heartrate").alias("avg_hr"),
    avg("average_watts").alias("avg_power"),
    spark_sum(col("trainer").cast("int")).alias("indoor_sessions"),
    spark_sum((~col("trainer")).cast("int")).alias("outdoor_sessions")
)

gold_yearly.write.option("mergeSchema", "true").mode("overwrite").saveAsTable("gold_strava_yearly_summary")


print("Gold weekly, monthly, and yearly layers created successfully for Rob and Traci.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
