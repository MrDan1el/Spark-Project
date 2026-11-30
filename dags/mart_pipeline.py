import os
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

from common.callbacks import on_failure_alert, on_retry_alert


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
        timeout=30
    )
    resp.raise_for_status()
    return resp.text.strip() == "1"


def validate_staging_callable(**context):
    '''Запускает набор проверок Data Quality для витрины.'''

    from src.data_quality import run_data_quality
    run_data_quality(context['ds'])


def promote_to_prod_callable(**context):
    '''Заменяет партицию в prod данными из staging за date_str.'''
    
    from src.clickhouse_ops import promote_partition_to_prod
    promote_partition_to_prod(context["ds"])


def validate_prod_callable(**context):
    '''Проверяет наличие данных в итоговой витрине.'''

    from src.data_quality import check_row_count
    check_row_count(context["ds"], f'{CLICKHOUSE_OUTPUT_DB}.customer_detailed')


default_args = {
    'owner': 'user',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 11, 1),
    'on_failure_callback': on_failure_alert,
    'on_retray_callback': on_retry_alert
}

with DAG(
    dag_id='mart_pipeline',
    description="Строит витрину customer_detailed и сохраняет в ClickHouse",
    default_args=default_args,
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'spark', 'data mart'],
) as dag:
    
    with TaskGroup("wait_sensors") as wait_group:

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

    with TaskGroup("etl_pipeline") as pipeline_group:

        build_mart_to_staging = SparkSubmitOperator(
            task_id="build_mart_to_staging",
            conn_id="spark_default",
            application="/opt/airflow/src/mart_builder.py",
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
                "spark.sql.shuffle.partitions": "8",
                "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
                "spark.hadoop.fs.s3a.access.key": "minioadmin",
                "spark.hadoop.fs.s3a.secret.key": "minioadmin",
                "spark.hadoop.fs.s3a.path.style.access": "true",
                "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
                "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
                "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
            },
            env_vars={"PYTHONPATH": "/opt/airflow"},
            verbose=False,
            execution_timeout=timedelta(minutes=30)
        )

        validate_staging = PythonOperator(
            task_id="validate_staging",
            python_callable=validate_staging_callable,
        )

        promote_to_prod = PythonOperator(
            task_id="promote_to_prod",
            python_callable=promote_to_prod_callable,
        )

        validate_prod = PythonOperator(
            task_id="validate_prod",
            python_callable=validate_prod_callable,
        )

        build_mart_to_staging >> validate_staging >> promote_to_prod >> validate_prod

    wait_group >> pipeline_group