from datetime import datetime, timedelta
import logging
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

LOGGER = logging.getLogger(__name__)


def task_generate(logical_date: datetime) -> None:
    run_date = logical_date.date()
    generate_orders(
        PROJECT_ROOT / "data/raw",
        seed=int(run_date.strftime("%Y%m%d")),
        run_date=run_date,
    )


def task_bronze() -> None:
    ingest_bronze(
        PROJECT_ROOT / "data/raw",
        PROJECT_ROOT / "data/bronze/orders",
    )


def task_silver() -> None:
    process_silver(
        PROJECT_ROOT / "data/bronze/orders",
        PROJECT_ROOT / "data/silver/orders",
    )


def task_gold() -> None:
    aggregate_gold(
        PROJECT_ROOT / "data/silver/orders",
        PROJECT_ROOT / "data/gold",
    )


def task_success_notification() -> None:
    LOGGER.info("Retail data pipeline completed successfully.")


default_args = {
    "owner": "retail-data",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="retail_pipeline",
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
    success_notification = PythonOperator(
        task_id="success_notification",
        python_callable=task_success_notification,
    )

    generate >> bronze >> silver >> gold >> success_notification
