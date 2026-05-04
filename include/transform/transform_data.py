import json
import logging
from datetime import datetime

from io import BytesIO
import pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

logging.basicConfig(level=logging.INFO)

BUCKET_NAME = "airflow"
S3_CONN_ID = "minio_s3_connection"


def transform_data(s3_raw_path: str, logical_date: datetime) -> str:

    columns = [
        "icao24", "callsign", "origin_country", "time_position",
        "last_contact", "longitude", "latitude", "baro_altitude",
        "on_ground", "velocity", "heading", "vertical_rate",
        "sensors", "geo_altitude", "squawk", "spi", "position_source",
    ]

    hook = S3Hook(aws_conn_id=S3_CONN_ID)

    # Parse bucket and key from the s3:// path
    raw_key = s3_raw_path.replace(f"s3://{BUCKET_NAME}/", "")

    raw_obj = hook.get_key(key=raw_key, bucket_name=BUCKET_NAME)
    states = json.loads(raw_obj.get()["Body"].read().decode("utf-8"))

    # basic transformations
    df = pd.DataFrame(states, columns=columns)

    df["on_ground"] = df["on_ground"].apply(
        lambda x: bool(x) if pd.notnull(x) else None
    )

    df["ingested_at"] = logical_date
    df = df.dropna(subset=["longitude", "latitude"])
    df["callsign"] = df["callsign"].str.strip()

    df = df.drop(columns=['sensors'])

    # Write parquet in memory, then upload
    buffer = BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    date_str = logical_date.strftime("%Y-%m-%d")
    s3_key = f"transformed/date={date_str}/flight_data.parquet"

    hook.load_bytes(
        bytes_data=buffer.getvalue(),
        key=s3_key,
        bucket_name=BUCKET_NAME,
        replace=True,
    )


    logging.info(f"Uploaded transformed data to s3://{BUCKET_NAME}/{s3_key}")
    return f"s3://{BUCKET_NAME}/{s3_key}"
