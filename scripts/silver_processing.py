import argparse
from pathlib import Path

import pandas as pd


def process_silver(source: Path, destination: Path) -> pd.DataFrame:
    frame = pd.read_parquet(source)
    required = {
        "order_id", "order_timestamp", "store", "category",
        "quantity", "unit_price", "discount", "payment_mode",
    }
    missing = required.difference(frame.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    frame = frame.drop_duplicates(subset=["order_id"])
    frame["order_timestamp"] = pd.to_datetime(frame["order_timestamp"], errors="coerce")
    numeric = ["quantity", "unit_price", "discount"]
    for column in numeric:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")

    frame = frame.dropna(subset=["order_id", "order_timestamp", "store", "quantity", "unit_price"])
    frame = frame[(frame["quantity"] > 0) & (frame["unit_price"] >= 0)]
    frame["discount"] = frame["discount"].fillna(0).clip(0, 100)
    frame["gross_amount"] = frame["quantity"] * frame["unit_price"]
    frame["net_amount"] = frame["gross_amount"] * (1 - frame["discount"] / 100)

    destination.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(destination, index=False)
    return frame


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Clean and standardize bronze orders")
    parser.add_argument("--source", type=Path, default=Path("data/bronze/orders.parquet"))
    parser.add_argument("--destination", type=Path, default=Path("data/silver/orders.parquet"))
    args = parser.parse_args()
    process_silver(args.source, args.destination)
