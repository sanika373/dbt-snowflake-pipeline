"""
load_raw.py
-----------
Downloads NYC TLC Yellow Taxi parquet files from the public S3 bucket
and loads them into Snowflake RAW layer using batch inserts.

Usage:
    python scripts/load_raw.py --year 2023 --month 1
    python scripts/load_raw.py --year 2023 --month 1 --month 2 --month 3
"""

import argparse
import os
import logging
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# NYC TLC public S3 - no auth needed
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"

COLUMN_MAPPING = {
    "tpep_pickup_datetime":  "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "PULocationID":          "pickup_location_id",
    "DOLocationID":          "dropoff_location_id",
    "passenger_count":       "passenger_count",
    "trip_distance":         "trip_distance",
    "fare_amount":           "fare_amount",
    "tip_amount":            "tip_amount",
    "total_amount":          "total_amount",
    "payment_type":          "payment_type",
    "RatecodeID":            "rate_code_id",
}

def get_snowflake_connection():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "NYC_TAXI"),
        schema="RAW",
        role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
    )

def download_data(year: int, month: int) -> pd.DataFrame:
    url = BASE_URL.format(year=year, month=month)
    logger.info(f"Downloading: {url}")
    df = pd.read_parquet(url)
    logger.info(f"Downloaded {len(df):,} rows for {year}-{month:02d}")
    return df

def clean_and_rename(df: pd.DataFrame) -> pd.DataFrame:
    # Keep only mapped columns
    df = df[[col for col in COLUMN_MAPPING if col in df.columns]].copy()
    df = df.rename(columns=COLUMN_MAPPING)

    # Basic cleaning before raw load
    df = df.dropna(subset=["pickup_datetime", "dropoff_datetime"])
    df["pickup_datetime"]  = pd.to_datetime(df["pickup_datetime"])
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"])

    # Add load metadata
    df["_loaded_at"] = pd.Timestamp.utcnow()

    # Uppercase columns for Snowflake
    df.columns = [c.upper() for c in df.columns]
    return df

def load_to_snowflake(df: pd.DataFrame, year: int, month: int):
    conn = get_snowflake_connection()
    try:
        success, nchunks, nrows, _ = write_pandas(
            conn=conn,
            df=df,
            table_name="TAXI_TRIPS_RAW",
            auto_create_table=True,
            overwrite=False,
            chunk_size=50_000,
        )
        logger.info(f"Loaded {nrows:,} rows in {nchunks} chunks for {year}-{month:02d}")
    finally:
        conn.close()

def main():
    parser = argparse.ArgumentParser(description="Load NYC TLC data into Snowflake")
    parser.add_argument("--year",  type=int, required=True)
    parser.add_argument("--month", type=int, nargs="+", required=True)
    args = parser.parse_args()

    for month in args.month:
        logger.info(f"--- Processing {args.year}-{month:02d} ---")
        df = download_data(args.year, month)
        df = clean_and_rename(df)
        load_to_snowflake(df, args.year, month)
        logger.info(f"✅ Done: {args.year}-{month:02d}")

if __name__ == "__main__":
    main()
