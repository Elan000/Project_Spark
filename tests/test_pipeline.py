import hashlib
import os
from datetime import date
from pathlib import Path
import shutil

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from scripts.generate_orders import generate_orders
from scripts.bronze_ingestion import file_sha256, find_latest_csv, ingest_bronze
from scripts.silver_processing import process_silver
from scripts.gold_aggregation import aggregate_gold


def test_find_latest_csv_selects_most_recent_file(tmp_path):
    older = tmp_path / "2026-11-20" / "orders.csv"
    latest = tmp_path / "2026-11-21" / "orders.csv"
    older.parent.mkdir()
    latest.parent.mkdir()
    older.write_text("order_id\n1\n")
    latest.write_text("order_id\n2\n")
    os.utime(older, (1_000, 1_000))
    os.utime(latest, (2_000, 2_000))

    assert find_latest_csv(tmp_path) == latest


def test_find_latest_csv_raises_when_no_csv_exists(tmp_path):
    with pytest.raises(FileNotFoundError, match="No CSV files"):
        find_latest_csv(tmp_path)


def test_ingest_bronze_recovers_windows_metadata_path(tmp_path):
    raw_directory = tmp_path / "raw"
    raw_directory.mkdir()
    source_file = raw_directory / "orders.csv"
    source_file.write_text("order_id\n1\n", encoding="utf-8")
    destination = tmp_path / "bronze" / "orders"
    content_hash = file_sha256(source_file)
    batch_id = hashlib.sha256(
        f"orders.csv\0{content_hash}".encode("utf-8")
    ).hexdigest()
    batch_output = destination / f"batch_{batch_id}"
    batch_output.mkdir(parents=True)
    (batch_output / "_SUCCESS").touch()

    metadata_path = destination.parent / "processed_files.csv"
    metadata_path.write_text(
        "source_path,file_hash,processed_at,output_path\n"
        f"orders.csv,{content_hash},2026-12-01T00:00:00+00:00,"
        "C:\\Users\\example\\retail-lakehouse\\data\\bronze\\orders\\"
        f"batch_{batch_id}\n",
        encoding="utf-8",
    )

    ingest_bronze(raw_directory, destination)

    metadata = pd.read_csv(metadata_path)
    assert metadata.loc[0, "output_path"] == str(batch_output.resolve())


def test_generate_orders_creates_daily_dataset(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    frame = generate_orders(seed=7)
    dataset_date = pd.Timestamp.now().date()
    output = Path("data/raw") / dataset_date.isoformat() / "orders.csv"

    assert len(frame) == 10_000
    assert frame.columns.tolist() == [
        "order_id",
        "customer_id",
        "customer_name",
        "product_id",
        "product_name",
        "category",
        "quantity",
        "unit_price",
        "order_amount",
        "payment_method",
        "city",
        "order_timestamp",
    ]
    assert output.is_file()
    assert frame["order_id"].is_unique
    assert (
        frame["order_amount"]
        == (frame["quantity"] * frame["unit_price"]).round(2)
    ).all()
    assert pd.to_datetime(frame["order_timestamp"]).dt.date.eq(dataset_date).all()


def test_end_to_end_pipeline(tmp_path):
    if shutil.which("java") is None:
        pytest.skip("A Java runtime is required to run PySpark locally")

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("retail-lakehouse-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        raw_directory = tmp_path / "raw"
        bronze = tmp_path / "bronze/orders"
        silver = tmp_path / "silver/orders.parquet"
        gold = tmp_path / "gold/daily.parquet"

        generate_orders(raw_directory, 20, 7, date(2026, 11, 21))
        raw = find_latest_csv(raw_directory)
        orders = pd.read_csv(raw)
        orders.columns = [
            "Order ID" if name == "order_id" else name
            for name in orders.columns
        ]
        duplicate = orders.iloc[[0]].copy()
        invalid_quantity = orders.iloc[[1]].copy()
        invalid_quantity["Order ID"] = "INVALID-QUANTITY"
        invalid_quantity["quantity"] = 0
        invalid_amount = orders.iloc[[2]].copy()
        invalid_amount["Order ID"] = "INVALID-AMOUNT"
        invalid_amount["order_amount"] = 0
        null_city = orders.iloc[[3]].copy()
        null_city["Order ID"] = "NULL-CITY"
        null_city["city"] = None
        invalid_timestamp = orders.iloc[[4]].copy()
        invalid_timestamp["Order ID"] = "INVALID-TIMESTAMP"
        invalid_timestamp["order_timestamp"] = "not-a-timestamp"
        orders = pd.concat(
            [
                orders,
                duplicate,
                invalid_quantity,
                invalid_amount,
                null_city,
                invalid_timestamp,
            ],
            ignore_index=True,
        )
        orders.to_csv(raw, index=False)

        ingest_bronze(raw_directory, bronze, spark=spark)
        ingest_bronze(raw_directory, bronze, spark=spark)
        metadata_path = bronze.parent / "processed_files.csv"
        metadata = pd.read_csv(metadata_path)
        assert len(metadata) == 1

        generate_orders(raw_directory, 20, 11, date(2026, 11, 22))
        ingest_bronze(raw_directory, bronze, spark=spark)
        metadata = pd.read_csv(metadata_path)
        assert len(metadata) == 2
        assert (
            spark.read.option("recursiveFileLookup", "true")
            .parquet(str(bronze))
            .count()
            == 45
        )

        process_silver(bronze, silver, spark=spark)
        processed = spark.read.parquet(str(silver)).toPandas()
        aggregated = aggregate_gold(silver, gold)

        for table_name in (
            "gold_daily_sales",
            "gold_city_revenue",
            "gold_top_products",
            "gold_customer_metrics",
        ):
            assert (gold.parent / table_name).is_dir()
        assert len(processed) == 40
        assert "order_id" in processed.columns
        assert processed["order_id"].is_unique
        assert (processed["quantity"] > 0).all()
        assert (processed["order_amount"] > 0).all()
        assert {"order_count", "units_sold", "net_revenue"} <= set(aggregated.columns)
        assert {"ingestion_timestamp", "source_file"} <= set(processed.columns)
        assert processed["source_file"].eq("orders.csv").all()
        assert processed["source_path"].nunique() == 2
    finally:
        spark.stop()
