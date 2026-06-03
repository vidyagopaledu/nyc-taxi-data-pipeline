import os
from google.cloud import storage

KEY_PATH = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\keys\coral-lightning-497519-h6-b1414fcc3084.json"
# Destination path inside GCS


client = storage.Client.from_service_account_json(KEY_PATH)
bucket = client.bucket("nyc-taxi-data-lake1")
blob = bucket.blob("silver/yellow_tripdata_2026-04.parquet")
download_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\silver_yellow_tripdata_2026-04.parquet"