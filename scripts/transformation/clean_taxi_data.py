import pandas as pd

df = pd.read_parquet(r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\raw\yellow_tripdata_2026-04.parquet")
print(df.head(3))
# Remove nulls
df = df.dropna()

# Remove negative fares
df = df[df["fare_amount"]>0]

# Convert timestamps
df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"])
df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"])

# calculate trip duration

df["trip_duration_minutes"] =(df["tpep_dropoff_datetime"]-df["tpep_pickup_datetime"]).dt.total_seconds()/60
print(df.head(3))
# Save processed data

df.to_parquet(r"C:\Users\gopal\python_projects\Newyork_city_taxi_datapipeline\data\processed\cleaned_taxi_data")

df["trip_duration_minutes"] =(df["tpep_dropoff_datetime"]-df["tpep_pickup_datetime"]).dt.total_seconds()/60
