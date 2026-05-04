import logging
import uuid
from io import BytesIO

import pandas as pd
from sqlalchemy import text
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

logging.basicConfig(level=logging.INFO)

BUCKET_NAME = "airflow"
S3_CONN_ID = "minio_s3_connection"


def upsert_flight_data(s3_parquet_path: str):

    hook = S3Hook(aws_conn_id=S3_CONN_ID)

    # Extract key
    parquet_key = s3_parquet_path.replace(f"s3://{BUCKET_NAME}/", "")

    # Read parquet
    obj = hook.get_key(key=parquet_key, bucket_name=BUCKET_NAME)
    parquet_bytes = obj.get()["Body"].read()

    df = pd.read_parquet(BytesIO(parquet_bytes))

    if df.empty:
        raise ValueError("No data to load into Postgres")

    pg_hook = PostgresHook(postgres_conn_id="postgres_connection_id")
    engine = pg_hook.get_sqlalchemy_engine()

    staging_table = f"staging_flights_{uuid.uuid4().hex[:8]}"

    try:
        # Load into staging
        df.to_sql(
            name=staging_table,
            con=engine,
            schema="aviation_data",
            if_exists="replace",
            index=False,
        )

        upsert_query = f"""
        INSERT INTO aviation_data.flights (
            icao24, callsign, origin_country, time_position,
            last_contact, longitude, latitude, baro_altitude,
            on_ground, velocity, heading, vertical_rate,
            geo_altitude, squawk, spi, position_source,
            ingested_at
        )
        SELECT
            icao24, callsign, origin_country, time_position,
            last_contact, longitude, latitude, baro_altitude,
            on_ground, velocity, heading, vertical_rate,
            geo_altitude, squawk, spi, position_source,
            ingested_at
        FROM aviation_data.{staging_table}
        ON CONFLICT (icao24, last_contact)
        DO UPDATE SET
            last_contact = EXCLUDED.last_contact,
            longitude = EXCLUDED.longitude,
            latitude = EXCLUDED.latitude,
            velocity = EXCLUDED.velocity;
        """

        with engine.begin() as conn:
            conn.execute(text(upsert_query))

    except Exception as e:
        logging.error(f"Load failed: {e}")
        raise

    finally:
        # Always clean up staging
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS aviation_data.{staging_table}"))
            logging.info("Staging table dropped.")