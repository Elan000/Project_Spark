import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd


def generate_orders(output_path: Path, rows: int, seed: int = 42) -> pd.DataFrame:
    random.seed(seed)
    start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    data = []
    stores = ["Store-A", "Store-B", "Store-C"]
    categories = ["Grocery", "Electronics", "Clothing", "Home"]
    payment_modes = ["Card", "Cash", "UPI"]

    for order_id in range(1, rows + 1):
        quantity = random.randint(1, 5)
        unit_price = round(random.uniform(50, 5000), 2)
        data.append(
            {
                "order_id": f"ORD-{order_id:06d}",
                "order_timestamp": start - timedelta(minutes=random.randint(0, 10080)),
                "store": random.choice(stores),
                "category": random.choice(categories),
                "quantity": quantity,
                "unit_price": unit_price,
                "discount": round(random.uniform(0, 20), 2),
                "payment_mode": random.choice(payment_modes),
            }
        )

    frame = pd.DataFrame(data)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output_path, index=False)
    return frame


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate synthetic retail orders")
    parser.add_argument("--output", type=Path, default=Path("data/raw/orders.csv"))
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate_orders(args.output, args.rows, args.seed)
