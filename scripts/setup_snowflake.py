"""
setup_snowflake.py
------------------
One-time setup: creates the Snowflake database, schemas, and warehouse
needed for the pipeline. Run this before anything else.

Usage:
    python scripts/setup_snowflake.py
"""

import os
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

SETUP_SQL = """
-- Database
CREATE DATABASE IF NOT EXISTS NYC_TAXI;

-- Schemas
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.RAW;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.STAGING;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.INTERMEDIATE;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.MARTS;

-- Warehouse (X-Small is free tier)
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

-- Raw table
CREATE TABLE IF NOT EXISTS NYC_TAXI.RAW.TAXI_TRIPS_RAW (
    PICKUP_DATETIME     TIMESTAMP_NTZ,
    DROPOFF_DATETIME    TIMESTAMP_NTZ,
    PICKUP_LOCATION_ID  NUMBER,
    DROPOFF_LOCATION_ID NUMBER,
    PASSENGER_COUNT     NUMBER,
    TRIP_DISTANCE       FLOAT,
    FARE_AMOUNT         FLOAT,
    TIP_AMOUNT          FLOAT,
    TOTAL_AMOUNT        FLOAT,
    PAYMENT_TYPE        NUMBER,
    RATE_CODE_ID        NUMBER,
    _LOADED_AT          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
"""

def main():
    conn = snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
    )
    cursor = conn.cursor()
    for statement in SETUP_SQL.strip().split(";"):
        stmt = statement.strip()
        if stmt:
            print(f"Running: {stmt[:60]}...")
            cursor.execute(stmt)
    conn.close()
    print("✅ Snowflake setup complete!")

if __name__ == "__main__":
    main()
