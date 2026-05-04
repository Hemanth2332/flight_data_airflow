from datetime import timedelta, datetime
from airflow.sdk import dag, task

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    "owner": "airflow",
    "retries": 5,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="minio_pg_connection_test",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    default_args=default_args,
    catchup=False,
)
def minio_pg_connection_test():

    test_s3 = S3KeySensor(
        task_id="test_s3_connection",
        bucket_name="airflow",
        bucket_key="my_image.jpeg",
        aws_conn_id="minio_s3_connection",
        poke_interval=10,
        timeout=60,
    )

    @task
    def test_pg():
        hook = PostgresHook(postgres_conn_id="postgres_connection_id")
        conn = hook.get_conn()
        print("Postgres connection successful!")
        conn.close()

    pg_task = test_pg()



minio_pg_connection_test()