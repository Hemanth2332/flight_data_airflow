import json
import logging
from datetime import datetime

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

logging.basicConfig(level=logging.INFO)

BUCKET_NAME = "airflow"
S3_CONN_ID = "minio_s3_connection"


def fetch_flights(logical_date: datetime) -> str:

    url = "https://opensky-network.org/api/states/all"
    response = requests.get(url)

    if response.status_code != 200:
        raise Exception(f"API failed: {response.status_code}")

    states = response.json()["states"]
    date_str = logical_date.strftime("%Y-%m-%d")
    s3_key = f"raw_data/date={date_str}/flight_data.json"

    hook = S3Hook(aws_conn_id=S3_CONN_ID)
    
    hook.load_string(
        string_data=json.dumps(states),
        key=s3_key,
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    logging.info(f"Uploaded raw data to s3://{BUCKET_NAME}/{s3_key}")

    return f"s3://{BUCKET_NAME}/{s3_key}"
