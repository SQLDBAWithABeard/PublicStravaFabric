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

#comments for later

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

import datetime as dt
from pyspark.sql.functions import col, max as spark_max

def get_latest_epoch(athlete_id: int) -> int:
    """
    Returns the latest start_date (epoch seconds) for a given athlete_id
    from the Silver table. If no data exists, returns 0.
    """
    silver = spark.table("silver_strava_activities")

    latest_row = silver.filter(col("athlete_id") == athlete_id) \
                       .select(spark_max("start_date").alias("latest_date")) \
                       .collect()[0]

    latest_date = latest_row["latest_date"]
    print("Traci latest data:", latest_date)
    print("Traci latest data:", latest_row)
    if latest_date is None:
        return 0  # no data yet, fetch everything
    else:
        return int(latest_date.timestamp())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 1: Imports and config
import os
import time
import json
import datetime as dt
import requests

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
spark = SparkSession.builder.getOrCreate()

# Load credentials (recommend storing in Fabric secrets or environment variables)
# Create your strava app to get these values: https://developers.strava.com/docs/getting-started/
CLIENT_ID = os.getenv("STRAVA_CLIENT_ID", "11111")
# Add your own default values or use environment variables / Fabric secrets
CLIENT_SECRET = os.getenv("STRAVA_CLIENT_SECRET", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
# Add your own default values or use environment variables / Fabric secrets
REFRESH_TOKEN = os.getenv("STRAVA_REFRESH_TOKEN", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

TOKEN_URL = "https://www.strava.com/oauth/token"
ACTIVITIES_URL = "https://www.strava.com/api/v3/activities"

# Optional: proxy support (if your environment requires it)
PROXIES = None  # e.g., {"http": "http://proxy:port", "https": "http://proxy:port"}
TIMEOUT = (10, 30)  # connect, read



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: Function to get access token via refresh token
def get_access_token(client_id, client_secret, refresh_token):
    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
    }
    resp = requests.post(TOKEN_URL, data=payload)
    resp.raise_for_status()
    data = resp.json()
    return data["access_token"], data

access_token, token_meta = get_access_token(CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN)
print("Access token obtained. Expires in (sec):", token_meta.get("expires_in"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: Incremental Bronze ingestion loop

    # If no silver data yet, choose a sensible start (e.g., 6 months ago)
# after_epoch = int((dt.datetime.utcnow() - dt.timedelta(days=5000)).timestamp())

# print("Incremental 'after' epoch:", after_epoch)

# Cell: Get Traci's latest epoch
traci_latest_epoch = get_latest_epoch(57680610)
print("Traci latest epoch:", traci_latest_epoch)


def fetch_page(page, per_page=100):
    # Use rob_latest_epoch as the 'after' parameter in Strava API calls
    headers = {"Authorization": f"Bearer {access_token}"}
    p = {"page": page, "per_page": per_page, "after": traci_latest_epoch}
    r = requests.get(ACTIVITIES_URL, headers=headers, params=p, timeout=TIMEOUT, proxies=PROXIES)
    if r.status_code == 429:
        # Rate limit backoff
        time.sleep(15)
        r = requests.get(ACTIVITIES_URL, headers=headers, params=p, timeout=TIMEOUT, proxies=PROXIES)
    r.raise_for_status()
    return r.json()

page = 1
per_page = 100
all_pages = []

while True:
    data = fetch_page(page, per_page=per_page)
    if not data:  # empty -> stop
        break
    all_pages.append({"page": page, "ingested_at": dt.datetime.utcnow().isoformat(), "raw_json": json.dumps(data)})
    page += 1

if all_pages:
    inc_bronze_df = spark.createDataFrame(all_pages)
    inc_bronze_df.write.mode("append").saveAsTable("bronze_strava_activities")
    print(f"Bronze incremental write complete. Pages ingested: {len(all_pages)}")
else:
    print("No new activities to ingest.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
