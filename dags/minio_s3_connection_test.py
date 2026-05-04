from datetime import timedelta
from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'retries': 5,
    'retry_delay': timedelta(minutes=10) 
}

with DAG(
    dag_id="minio_s3_connection_test",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    default_args=default_args,
    catchup=False,
) as dag:
    test_sensor = S3KeySensor(
        task_id="test_sensor",
        bucket_name="airflow",
        bucket_key="my_image.jpeg",
        aws_conn_id="minio_s3_connection",
    )