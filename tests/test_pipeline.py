from pathlib import Path
import tempfile

import pandas as pd

from scripts.generate_orders import generate_orders
from scripts.bronze_ingestion import ingest_bronze
from scripts.silver_processing import process_silver
from scripts.gold_aggregation import aggregate_gold


def test_end_to_end_pipeline():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        raw = root / "raw/orders.csv"
        bronze = root / "bronze/orders.parquet"
        silver = root / "silver/orders.parquet"
        gold = root / "gold/daily.parquet"

        generate_orders(raw, 20, 7)
        ingest_bronze(raw, bronze)
        processed = process_silver(bronze, silver)
        aggregated = aggregate_gold(silver, gold)

        assert not processed.empty
        assert not aggregated.empty
        assert {"order_count", "units_sold", "net_revenue"} <= set(aggregated.columns)
