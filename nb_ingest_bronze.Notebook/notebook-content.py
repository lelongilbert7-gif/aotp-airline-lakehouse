# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7a33710b-f2f9-47f4-8952-05a3a306dfb3",
# META       "default_lakehouse_name": "lh_aotp",
# META       "default_lakehouse_workspace_id": "61baf827-8f24-4442-b169-65fe894f8e57",
# META       "known_lakehouses": [
# META         {
# META           "id": "7a33710b-f2f9-47f4-8952-05a3a306dfb3"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "9f793f23-8b79-a86c-43b6-dead40ef4b4e",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

import requests, zipfile, io, os

dest = "/lakehouse/default/Files/landing/flights"
os.makedirs(dest, exist_ok=True)

months = [(2023, 1)]
base = ("https://transtats.bts.gov/PREZIP/"
        "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{y}_{m}.zip")
headers = {"User-Agent": "Mozilla/5.0"}

for y, m in months:
    url = base.format(y=y, m=m)
    print("Downloading", url)
    r = requests.get(url, headers=headers, timeout=300, verify=False)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        z.extractall(dest)
    print("Extracted:", z.namelist())

print("Done")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
print(os.listdir("/lakehouse/default/Files/landing/flights"))

df = spark.read.option("header", True).csv("Files/landing/flights/*.csv")
print("Row count:", df.count())
print("Columns:", df.columns[:15])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

raw = (spark.read
       .option("header", True)
       .option("inferSchema", False)
       .csv("Files/landing/flights/*.csv"))

bronze = (raw
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name()))

(bronze.write
       .format("delta")
       .mode("append")
       .saveAsTable("bronze_flights"))

print("Bronze rows:", spark.read.table("bronze_flights").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

b = spark.read.table("bronze_flights")

silver_flights = (b
    .withColumn("flight_date", F.to_date("FlightDate"))
    .withColumn("dep_delay_min", F.col("DepDelay").cast("double"))
    .withColumn("arr_delay_min", F.col("ArrDelay").cast("double"))
    .withColumn("is_cancelled", (F.col("Cancelled").cast("double") == 1).cast("int"))
    .withColumn("is_delayed_15", (F.col("dep_delay_min") >= 15).cast("int"))
    .withColumn("weather_delay_min", F.col("WeatherDelay").cast("double"))
    .withColumn("carrier_delay_min", F.col("CarrierDelay").cast("double"))
    .select("flight_date", "Reporting_Airline", "Origin", "Dest",
            "dep_delay_min", "arr_delay_min", "is_cancelled",
            "is_delayed_15", "CancellationCode",
            "weather_delay_min", "carrier_delay_min")
    .dropDuplicates())

(silver_flights.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_flights"))

print("Silver rows:", silver_flights.count())
silver_flights.show(3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

silver = spark.read.table("silver_flights")

gold_agg = (silver
    .groupBy("flight_date", "Reporting_Airline", "Origin", "Dest")
    .agg(
        F.count("*").alias("total_flights"),
        F.avg("dep_delay_min").alias("avg_dep_delay"),
        F.sum("is_cancelled").alias("total_cancelled"),
        F.avg("is_cancelled").alias("cancel_rate"),
        F.avg("is_delayed_15").alias("delay15_rate"),
        F.sum("weather_delay_min").alias("total_weather_delay_min"),
        F.sum("carrier_delay_min").alias("total_carrier_delay_min")
    )
    .withColumn("ontime_rate", F.round(1 - F.col("delay15_rate"), 4))
    .withColumn("avg_dep_delay", F.round("avg_dep_delay", 2)))

(gold_agg.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold_agg_carrier_daily"))

print("Gold rows:", gold_agg.count())
gold_agg.orderBy(F.col("avg_dep_delay").desc()).show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Verify dimension shortcuts are readable from Spark
airlines = spark.read.table("dbo_1.dim_airline")
airports = spark.read.table("dbo_1.dim_airport")

print("Airlines:", airlines.count())
print("Airports:", airports.count())

airlines.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests, time
from pyspark.sql import Row
from pyspark.sql import functions as F

airports = (spark.read.table("dbo_1.dim_airport")
            .select("iata_code", "latitude", "longitude")
            .collect())

rows = []
failed = []

for a in airports:
    url = ("https://archive-api.open-meteo.com/v1/archive"
           f"?latitude={a.latitude}&longitude={a.longitude}"
           "&start_date=2023-01-01&end_date=2023-01-31"
           "&daily=temperature_2m_max,temperature_2m_min,"
           "precipitation_sum,snowfall_sum,wind_speed_10m_max"
           "&timezone=UTC")
    try:
        r = requests.get(url, timeout=120)  # increased to 120s
        r.raise_for_status()
        d = r.json().get("daily", {})
        for i, day in enumerate(d.get("time", [])):
            rows.append(Row(
                iata_code    = a.iata_code,
                weather_date = day,
                precip_mm    = float(d["precipitation_sum"][i] or 0),
                snow_cm      = float(d["snowfall_sum"][i] or 0),
                wind_max     = float(d["wind_speed_10m_max"][i] or 0),
                tmax         = float(d["temperature_2m_max"][i] or 0),
                tmin         = float(d["temperature_2m_min"][i] or 0)
            ))
        print(f"✓ {a.iata_code}")
    except Exception as e:
        print(f"✗ {a.iata_code} — {e}")
        failed.append(a.iata_code)
    time.sleep(1)

print(f"\nDone. {len(rows)} rows, {len(failed)} failed: {failed}")

weather_df = (spark.createDataFrame(rows)
              .withColumn("_ingest_ts", F.current_timestamp()))

(weather_df.write.format("delta")
    .mode("overwrite")
    .saveAsTable("bronze_weather"))

print("Weather rows written:", weather_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests, time
from pyspark.sql import Row
from pyspark.sql import functions as F

# Only retry the 3 that failed
failed_airports = (spark.read.table("dbo_1.dim_airport")
    .filter("iata_code IN ('JFK', 'MCO', 'MSP')")
    .select("iata_code", "latitude", "longitude")
    .collect())

rows = []
for a in failed_airports:
    url = ("https://archive-api.open-meteo.com/v1/archive"
           f"?latitude={a.latitude}&longitude={a.longitude}"
           "&start_date=2023-01-01&end_date=2023-01-31"
           "&daily=temperature_2m_max,temperature_2m_min,"
           "precipitation_sum,snowfall_sum,wind_speed_10m_max"
           "&timezone=UTC")
    try:
        r = requests.get(url, timeout=180)
        r.raise_for_status()
        d = r.json().get("daily", {})
        for i, day in enumerate(d.get("time", [])):
            rows.append(Row(
                iata_code    = a.iata_code,
                weather_date = day,
                precip_mm    = float(d["precipitation_sum"][i] or 0),
                snow_cm      = float(d["snowfall_sum"][i] or 0),
                wind_max     = float(d["wind_speed_10m_max"][i] or 0),
                tmax         = float(d["temperature_2m_max"][i] or 0),
                tmin         = float(d["temperature_2m_min"][i] or 0)
            ))
        print(f"✓ {a.iata_code}")
    except Exception as e:
        print(f"✗ {a.iata_code} — {e}")
    time.sleep(2)

# Append to existing bronze_weather
retry_df = (spark.createDataFrame(rows)
            .withColumn("_ingest_ts", F.current_timestamp()))

(retry_df.write.format("delta")
    .mode("append")
    .saveAsTable("bronze_weather"))

print("Total weather rows now:", spark.read.table("bronze_weather").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

b = spark.read.table("bronze_flights")
w = spark.read.table("bronze_weather")

silver_flights = (b
    .withColumn("flight_date", F.to_date("FlightDate"))
    .withColumn("dep_delay_min", F.col("DepDelay").cast("double"))
    .withColumn("arr_delay_min", F.col("ArrDelay").cast("double"))
    .withColumn("is_cancelled", (F.col("Cancelled").cast("double") == 1).cast("int"))
    .withColumn("is_delayed_15", (F.col("dep_delay_min") >= 15).cast("int"))
    .withColumn("weather_delay_min", F.col("WeatherDelay").cast("double"))
    .withColumn("carrier_delay_min", F.col("CarrierDelay").cast("double"))
    .select("flight_date", "Reporting_Airline", "Origin", "Dest",
            "dep_delay_min", "arr_delay_min", "is_cancelled",
            "is_delayed_15", "CancellationCode",
            "weather_delay_min", "carrier_delay_min")
    .dropDuplicates()
    .join(w.select(
            F.col("iata_code"),
            F.to_date("weather_date").alias("weather_date"),
            "precip_mm", "snow_cm", "wind_max", "tmax", "tmin"),
        (F.col("Origin") == F.col("iata_code")) &
        (F.col("flight_date") == F.col("weather_date")),
        "left")
    .drop("iata_code", "weather_date"))

(silver_flights.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_flights"))

print("Silver rows:", silver_flights.count())
silver_flights.show(3)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

silver = spark.read.table("silver_flights")

gold_agg = (silver
    .groupBy("flight_date", "Reporting_Airline", "Origin", "Dest")
    .agg(
        F.count("*").alias("total_flights"),
        F.avg("dep_delay_min").alias("avg_dep_delay"),
        F.sum("is_cancelled").alias("total_cancelled"),
        F.avg("is_cancelled").alias("cancel_rate"),
        F.avg("is_delayed_15").alias("delay15_rate"),
        F.sum("weather_delay_min").alias("total_weather_delay_min"),
        F.sum("carrier_delay_min").alias("total_carrier_delay_min"),
        F.avg("precip_mm").alias("avg_precip_mm"),
        F.avg("snow_cm").alias("avg_snow_cm"),
        F.avg("wind_max").alias("avg_wind_max")
    )
    .withColumn("ontime_rate", F.round(1 - F.col("delay15_rate"), 4))
    .withColumn("avg_dep_delay", F.round("avg_dep_delay", 2)))

(gold_agg.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_agg_carrier_daily"))

print("Gold rows:", gold_agg.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
