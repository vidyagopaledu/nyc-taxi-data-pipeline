#import pandas as pd
import shutil

#df = pd.read_parquet(r"C:\Users\gopal\python_projects\nyc-taxi-data-pipeline\data\raw\yellow_tripdata_2026-04.parquet")
#print(df.isnull().sum()[df.isnull().sum() > 0])

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour,dayofweek,month,year,round
import os

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"

output_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\spark_taxi_data"

spark = SparkSession.builder \
       .config("spark.hadoop.io.native.lib.available", "false") \
        .appName("TestSpark") \
        .getOrCreate()

print("Spark session created successfully!")

# Read parqet file

df = spark.read.parquet(r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\cleaned_taxi_data")


df = df.withColumn("pickup_hour",hour(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_day",dayofweek(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_month",month(col("tpep_pickup_datetime")))
df = df.withColumn("pickup_year",year(col("tpep_pickup_datetime")))

# filter the column trip_duration_minutes

df = df.filter(col("trip_duration_minutes")>0)
df = df.withColumn("tripr_duration_minutes",
                   round(col("trip_duration_minutes"),2)
                   )
if os.path.exists(output_path):
    shutil.rmtree(output_path)

df.write \
    .mode("overwrite") \
    .parquet(output_path)

# Testing
tdf = spark.read.parquet(r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\spark_taxi_data")
tdf.printSchema()

spark.stop()