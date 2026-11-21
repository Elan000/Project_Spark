from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path("/opt/airflow")
sys.path.insert(0, str(PROJECT_ROOT))

from scripts.generate_orders import generate_orders
from scripts.bronze_ingestion import ingest_bronze
from scripts.silver_processing import process_silver
from scripts.gold_aggregation import aggregate_gold


def task_generate() -> None:
    generate_orders(PROJECT_ROOT / "data/raw/orders.csv", 1000)


def task_bronze() -> None:
    ingest_bronze(
        PROJECT_ROOT / "data/raw/orders.csv",
        PROJECT_ROOT / "data/bronze/orders.parquet",
    )


def task_silver() -> None:
    process_silver(
        PROJECT_ROOT / "data/bronze/orders.parquet",
        PROJECT_ROOT / "data/silver/orders.parquet",
    )


def task_gold() -> None:
    aggregate_gold(
        PROJECT_ROOT / "data/silver/orders.parquet",
        PROJECT_ROOT / "data/gold/daily_store_category.parquet",
    )


default_args = {
    "owner": "retail-data",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="retail_lakehouse",
    description="Generate and transform synthetic retail orders",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["retail", "lakehouse"],
) as dag:
    generate = PythonOperator(task_id="generate_orders", python_callable=task_generate)
    bronze = PythonOperator(task_id="bronze_ingestion", python_callable=task_bronze)
    silver = PythonOperator(task_id="silver_processing", python_callable=task_silver)
    gold = PythonOperator(task_id="gold_aggregation", python_callable=task_gold)

    generate >> bronze >> silver >> gold
