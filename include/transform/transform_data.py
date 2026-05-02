import json
import pandas as pd


def transform_data(data_path, logical_date):
    columns = [
                "icao24", "callsign", "origin_country", "time_position",
                "last_contact", "longitude", "latitude", "baro_altitude",
                "on_ground", "velocity", "heading", "vertical_rate",
                "sensors", "geo_altitude", "squawk", "spi", "position_source"
            ]

    with open(data_path, "r") as f:
        states = json.load(f)

    df = pd.DataFrame(states, columns=columns)

    df["on_ground"] = df["on_ground"].apply(
        lambda x: bool(x) if pd.notnull(x) else None
    )

    df["ingested_at"] = logical_date
    df = df.dropna(subset=["longitude", "latitude"])
    df["callsign"] = df["callsign"].str.strip()

    df.to_parquet(f"/tmp/flight_data_{logical_date}.parquet", index=False)
    return f"/tmp/flight_data_{logical_date}.parquet"