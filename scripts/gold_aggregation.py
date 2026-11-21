import argparse
from pathlib import Path

import pandas as pd


def aggregate_gold(source: Path, destination: Path) -> pd.DataFrame:
    frame = pd.read_parquet(source)
    frame["order_date"] = frame["order_timestamp"].dt.normalize()

    gold = (
        frame.groupby(["order_date", "store", "category"], as_index=False)
        .agg(
            order_count=("order_id", "nunique"),
            units_sold=("quantity", "sum"),
            gross_revenue=("gross_amount", "sum"),
            net_revenue=("net_amount", "sum"),
        )
        .sort_values(["order_date", "store", "category"])
    )

    destination.parent.mkdir(parents=True, exist_ok=True)
    gold.to_parquet(destination, index=False)
    return gold


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create retail gold aggregations")
    parser.add_argument("--source", type=Path, default=Path("data/silver/orders.parquet"))
    parser.add_argument("--destination", type=Path, default=Path("data/gold/daily_store_category.parquet"))
    args = parser.parse_args()
    aggregate_gold(args.source, args.destination)
