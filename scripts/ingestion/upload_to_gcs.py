from google.cloud import storage
import os
os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")

client = storage.Client()
bucket = client.bucket("nyc-taxi-data-lake1")

# Read raw data
local_file_path = r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\raw\yellow_tripdata_2026-04.parquet"

# Destination path inside GCS
gcs_path = "bronze/yellow_tripdata_2026-04.parquet"

#Create blob
blob = bucket.blob(gcs_path)

# upload raw data file to GCS
blob.upload_from_filename(local_file_path)

print("Parquet file uploaded successfully to GCS")