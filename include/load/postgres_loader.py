import logging

import pandas as pd
from sqlalchemy import create_engine, text
import uuid
from airflow.providers.postgres.hooks.postgres import PostgresHook

logging.basicConfig(level=logging.INFO)

def upsert_flight_data(data_path):
    df = pd.read_parquet(data_path)

    hook = PostgresHook(postgres_conn_id="postgres_connection_id")
    engine = hook.get_sqlalchemy_engine()

    staging_table = f"staging_flights_{uuid.uuid4().hex[:8]}"

    try:
        df.to_sql(
            name=staging_table,
            con=engine,
            schema="aviation_data",
            if_exists="replace",
            index=False
        )

        upsert_query = f"""
        INSERT INTO aviation_data.flights (
            icao24, callsign, origin_country, time_position,
            last_contact, longitude, latitude, baro_altitude,
            on_ground, velocity, heading, vertical_rate,
            sensors, geo_altitude, squawk, spi, position_source,
            ingested_at
        )
        SELECT
            icao24, callsign, origin_country, time_position,
            last_contact, longitude, latitude, baro_altitude,
            on_ground, velocity, heading, vertical_rate,
            sensors, geo_altitude, squawk, spi, position_source,
            ingested_at
        FROM aviation_data.{staging_table}
        ON CONFLICT (icao24)
        DO UPDATE SET
            last_contact = EXCLUDED.last_contact,
            longitude = EXCLUDED.longitude,
            latitude = EXCLUDED.latitude,
            velocity = EXCLUDED.velocity;
        """

        with engine.begin() as conn:
            conn.execute(text(upsert_query))
            conn.execute(text(f"DROP TABLE aviation_data.{staging_table}"))

    except Exception as e:
        logging.error(f"Load failed: {e}")
        raise  # Re-raise so Airflow marks the task as failed
    
    finally:
        # 3. Always clean up the staging table
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS aviation_data.{staging_table}"))
            logging.info("Staging table dropped.")