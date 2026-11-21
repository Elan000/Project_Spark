import argparse
from pathlib import Path

import pandas as pd


def ingest_bronze(source: Path, destination: Path) -> pd.DataFrame:
    frame = pd.read_csv(source)
    destination.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(destination, index=False)
    return frame


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest raw retail orders into bronze")
    parser.add_argument("--source", type=Path, default=Path("data/raw/orders.csv"))
    parser.add_argument("--destination", type=Path, default=Path("data/bronze/orders.parquet"))
    args = parser.parse_args()
    ingest_bronze(args.source, args.destination)
