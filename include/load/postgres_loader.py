import pandas as pd
from sqlalchemy import create_engine, text
import uuid


def upsert_flight_data(data_path):
    df = pd.read_parquet(data_path)

    engine = create_engine("postgresql://airflow:airflow@postgres:5432/airflow")
    staging_table = f"staging_flights_{uuid.uuid4().hex[:8]}"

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
        on_ground::boolean, velocity, heading, vertical_rate,
        sensors, geo_altitude, squawk, spi::boolean, position_source,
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