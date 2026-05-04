from airflow.sdk import dag, task
from airflow.sdk import get_current_context
from datetime import datetime, timedelta

from include.extract.flight_extract import fetch_flights
from include.transform.transform_data import transform_data
from include.load.postgres_loader import upsert_flight_data


default_args = {
    'owner': 'airflow',
    'retries': 5,
    'retry_delay': timedelta(minutes=10) 
}

@dag(
    dag_id="flight_etl_dag",
    start_date=datetime(2026, 5, 1),
    default_args=default_args,
    schedule=None,
    catchup=False,
)
def flight_etl_dag():

    @task
    def extract_flight_data(logical_date=None):
        s3_path = fetch_flights(logical_date)
        return s3_path

    @task
    def transform(s3_raw_path, logical_date=None):
        s3_parquet_path = transform_data(s3_raw_path, logical_date)
        return s3_parquet_path

    @task
    def load(s3_parquet_path):
        upsert_flight_data(s3_parquet_path)

    raw = extract_flight_data()
    cleaned = transform(raw)
    load(cleaned)


flight_etl_dag()
