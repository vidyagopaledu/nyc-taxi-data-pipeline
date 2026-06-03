import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, dayofweek, month, year, round, unix_timestamp, to_timestamp
import os
from google.cloud import storage

KEY_PATH = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\keys\coral-lightning-497519-h6-b1414fcc3084.json"
# Destination path inside GCS
client = storage.Client.from_service_account_json(KEY_PATH)
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"

#client = storage.Client()
bucket = client.bucket("nyc-taxi-data-lake1")
blob = bucket.blob("bronze/yellow_tripdata_2026-04.parquet")
download_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\yellow_tripdata_2026-04.parquet"
output_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\spark_taxi_data"
#blob.download_to_filename(download_path)
#print("Data downloaded successfiully")

spark = SparkSession.builder \
       .config("spark.hadoop.io.native.lib.available", "false") \
        .appName("TestSpark") \
        .getOrCreate()

print("Spark session created successfully!")


df = spark.read.parquet(download_path)

#  Remove nulls
df = df.dropna()

# Remove negative fares
df = df.filter(col("fare_amount")>0)

# Convert timestamps
df.withColumn("tpep_pickup_datetime",to_timestamp("tpep_pickup_datetime"))
df.withColumn("tpep_dropoff_datetime",to_timestamp("tpep_dropoff_datetime"))

df = df.withColumn("pickup_hour",hour(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_day",dayofweek(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_month",month(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_year",year(col("tpep_pickup_datetime")))
df.printSchema()
# filter the column trip_duration_minutes
df = df.withColumn(
                "trip_duration_minutes",(
                         unix_timestamp("tpep_dropoff_datetime")-unix_timestamp("tpep_pickup_datetime")
                )/60
                )


df = df.filter(col("trip_duration_minutes")>0)
df = df.withColumn("trip_duration_minutes",
                  round(col("trip_duration_minutes"),2)
                  )

if os.path.exists(output_path):
     shutil.rmtree(output_path)

df.write \
    .mode("overwrite") \
    .parquet(output_path)

for file in os.listdir(output_path):

    local_file = os.path.join(output_path, file)

    blob = bucket.blob(
        f"silver/taxi_data/{file}"
    )

    blob.upload_from_filename(local_file)

print("Parquet file uploaded successfully to GCS")

# Testing
tdf = spark.read.parquet(r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\spark_taxi_data")
tdf.printSchema()
spark.stop()