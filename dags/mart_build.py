from datetime import datetime, timedelta
import requests
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sensors.python import PythonSensor


CLICKHOUSE_HTTP = f"http://{os.getenv('CLICKHOUSE_HOST', 'clickhouse')}:{os.getenv('CLICKHOUSE_PORT', '8123')}/"
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse")
CLICKHOUSE_INPUT_DB = os.getenv("CLICKHOUSE_INPUT_DB", "marketing")
CLICKHOUSE_OUTPUT_DB = os.getenv("CLICKHOUSE_OUTPUT_DB", "default")


def wait_visits_callable(**context) -> bool:
    '''Возвращает True, если в marketing.visits есть данные за ds.'''

    ds = context["ds"]
    resp = requests.post(
        CLICKHOUSE_HTTP,
        params={"user": CLICKHOUSE_USER, "password": CLICKHOUSE_PASSWORD},
        data=f"SELECT count() > 0 FROM {CLICKHOUSE_INPUT_DB}.visits WHERE toDate(visitDateTime) = '{ds}'",
    )
    resp.raise_for_status()
    return resp.text.strip() == "1"


def verify_mart_callable(**context):
    '''Проверяет, что данные за ds были загружены в ClickHouse'''
    
    ds = context["ds"]
    resp = requests.post(
        CLICKHOUSE_HTTP,
        params={"user": CLICKHOUSE_USER, "password": CLICKHOUSE_PASSWORD},
        data=f"SELECT count() FROM {CLICKHOUSE_OUTPUT_DB}.customer_detailed WHERE dt = '{ds}'",
    )
    resp.raise_for_status()

    count = int(resp.text.strip())
    if count == 0:
        raise ValueError(f"Витрина за dt={ds} пуста")
    
    context["ti"].xcom_push(key="mart_count", value=count)


default_args = {
    'owner': 'user',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 11, 1),
}

with DAG(
    dag_id='mart_build',
    description="Собирает витрину customer_detailed после готовности всех источников",
    default_args=default_args,
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'spark', 'data mart'],
) as dag:

    wait_visits = PythonSensor(
        task_id="wait_visits",
        python_callable=wait_visits_callable,
        poke_interval=60,
        timeout=60 * 60 * 2,
        mode="reschedule",
    )

    wait_costs = SqlSensor(
        task_id="wait_costs",
        conn_id="postgres_marketing",
        sql="SELECT count(*) > 0 FROM public.costs WHERE date = '{{ ds }}'",
        poke_interval=60,
        timeout=60 * 60 * 2,
        mode="reschedule",
    )

    wait_submits = S3KeySensor(
        task_id="wait_submits",
        bucket_name="raw",
        bucket_key="submits/dt={{ ds }}/data.parquet",
        aws_conn_id="minio_s3",
        poke_interval=60,
        timeout=60 * 60 * 2,
        mode="reschedule",
    )

    wait_deals = S3KeySensor(
        task_id="wait_deals",
        bucket_name="raw",
        bucket_key="deals/dt={{ ds }}/data.parquet",
        aws_conn_id="minio_s3",
        poke_interval=60,
        timeout=60 * 60 * 2,
        mode="reschedule",
    )

    build_mart = SparkSubmitOperator(
        task_id="build_mart",
        conn_id="spark_default",
        application="/opt/airflow/src/build_mart.py",
        application_args=["--date", "{{ ds }}"],
        name="build-mart-{{ ds }}",
        jars=(
            "/opt/spark-jars/hadoop-aws-3.5.0.jar,"
            "/opt/spark-jars/bundle-2.35.4.jar,"
            "/opt/spark-jars/analyticsaccelerator-s3-1.3.1.jar,"
            "/opt/spark-jars/wildfly-openssl-2.2.5.Final.jar,"
            "/opt/spark-jars/clickhouse-jdbc-0.9.8-all.jar,"
            "/opt/spark-jars/postgresql-42.7.4.jar"
        ),
        conf={
            "spark.executor.memory": "2g",
            "spark.driver.memory": "1g",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        },
        env_vars={"PYTHONPATH": "/opt/airflow"},
        verbose=True,
    )

    verify_mart = PythonOperator(
        task_id="verify_mart",
        python_callable=verify_mart_callable,
    )

    [wait_visits, wait_costs, wait_submits, wait_deals] >> build_mart >> verify_mart