import os
from google.cloud import storage
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    count,
    sum,
    avg,
    round
)

KEY_PATH = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\keys\coral-lightning-497519-h6-b1414fcc3084.json"
daily_summary_output = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\golden_data"
hourly_summary_output = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\golden_data\hourly_data"
location_summary_output = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\golden_data\location_data"
client = storage.Client.from_service_account_json(KEY_PATH)
bucket = client.bucket("nyc-taxi-data-lake1")
blob = bucket.blob("silver/yellow_tripdata_2026-04.parquet")
silver_download_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\silver_nyc__taxi_data"

client = storage.Client.from_service_account_json(KEY_PATH)
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"

blob = bucket.blob("gold/yellow_tripdata_2026-04.parquet")

spark = SparkSession.builder \
       .config("spark.hadoop.io.native.lib.available", "false") \
        .appName("TestSpark") \
        .getOrCreate()

print("Ṭable file - Spark session created successfully!")

blobs = bucket.list_blobs(prefix="silver/taxi_data/")

for blob in blobs:
    filename = blob.name.split("/")[-1]

    if filename.startswith("part-"):
        local_file = os.path.join(silver_download_path, filename)
        blob.download_to_filename(local_file)
        print(f"Downloaded {filename}")
print("Silver data downloaded successfully")

df = spark.read.parquet(silver_download_path)
df.printSchema()

# Create table daily_summary_df

daily_summary_df = df.withColumn(
    "pickup_date",
    to_date(col("tpep_pickup_datetime"))
).groupby("pickup_date").agg(
    count("*").alias("total_trips"),
    round(sum("total_amount"),2).alias("total_revenue"),
    round(avg("trip_distance"),2).alias("avg_trip_distance"),
    round(avg("trip_duration_minutes"),2).alias("avg_trip_duration")
)
daily_summary_df.show(10)
daily_summary_df.printSchema()

# save the table data
daily_summary_df.write \
    .mode("overwrite") \
    .parquet(daily_summary_output)

# Upload to GCS Gold layer
for file in os.listdir(daily_summary_output):

    local_file = os.path.join(daily_summary_output, file)

    blob = bucket.blob(
        f"gold/taxi_data/{file}"
    )

    blob.upload_from_filename(local_file)

print("Daily data uploaded successfully to Gold layer")
####--------------------------------------------------------------

hourly_summary_df = df.groupby("pickup_hour").agg(
    count("*").alias("total_trips"),
    round(sum("total_amount"),2).alias("total_revenue"),
    round(avg("trip_distance"),2).alias("avg_trip_distance"),
    round(avg("trip_duration_minutes"),2).alias("avg_trip_duration")
)
hourly_summary_df.orderBy("pickup_hour").show(24)

# save data

daily_summary_df.write \
    .mode("overwrite") \
    .parquet(hourly_summary_output)

# Upload to GCS Gold layer
for file in os.listdir(hourly_summary_output):

    local_file = os.path.join(hourly_summary_output, file)

    blob = bucket.blob(
        f"gold/hourly_taxi_data/{file}"
    )

    blob.upload_from_filename(local_file)

print("Hourly data uploaded successfully to Gold layer")
#############----------------------------------------

location_summary_df = df.groupby("PULocationID").agg(
    count("*").alias("total_trips"),
    round(sum("total_amount"),2).alias("total_revenue"),
    round(avg("trip_distance"),2).alias("avg_trip_distance"),
    round(avg("trip_duration_minutes"),2).alias("avg_trip_duration")
)
location_summary_df.orderBy("PULocationID").show(10)

# save data

location_summary_df.write \
    .mode("overwrite") \
    .parquet(location_summary_output)

# Upload to GCS Gold layer
for file in os.listdir(location_summary_output):

    local_file = os.path.join(location_summary_output, file)

    blob = bucket.blob(
        f"gold/location_taxi_data/{file}"
    )

    blob.upload_from_filename(local_file)

print("Loation data uploaded successfully to Gold layer")