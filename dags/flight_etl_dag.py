from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from datetime import datetime

from include.extract.flight_extract import fetch_flights
from include.transform.transform_data import transform_data
from include.load.postgres_loader import upsert_flight_data


@dag(
    dag_id="flight_etl_dag",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    catchup=False,
)
def flight_etl_dag():

    @task
    def extract_flight_data():
        data_path = fetch_flights()
        return data_path

    @task
    def transform(data_path):
        context = get_current_context()
        logical_date = context["logical_date"]
        transformed_path = transform_data(data_path, logical_date)
        return transformed_path
        

    @task
    def load(data_path):
        upsert_flight_data(data_path)


    raw = extract_flight_data()
    cleaned = transform(raw)
    load(cleaned)


flight_etl_dag()