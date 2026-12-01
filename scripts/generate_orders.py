import argparse
import logging
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
from faker import Faker


LOGGER = logging.getLogger(__name__)
ORDER_COLUMNS = [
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
PRODUCTS = [
    ("Rice", "Grocery", 2.50, 25.00),
    ("Olive Oil", "Grocery", 6.00, 35.00),
    ("Coffee", "Grocery", 5.00, 28.00),
    ("Pasta", "Grocery", 1.50, 12.00),
    ("Headphones", "Electronics", 19.99, 249.99),
    ("Blender", "Electronics", 29.99, 199.99),
    ("USB-C Charger", "Electronics", 9.99, 69.99),
    ("Wireless Mouse", "Electronics", 12.99, 89.99),
    ("T-Shirt", "Clothing", 9.99, 49.99),
    ("Jeans", "Clothing", 29.99, 119.99),
    ("Sneakers", "Clothing", 39.99, 179.99),
    ("Jacket", "Clothing", 49.99, 249.99),
    ("Bed Sheets", "Home", 19.99, 99.99),
    ("Cookware Set", "Home", 34.99, 199.99),
    ("Desk Lamp", "Home", 14.99, 89.99),
    ("Bath Towel Set", "Home", 12.99, 69.99),
]
PAYMENT_METHODS = ["Credit Card", "Debit Card", "UPI", "Cash", "Gift Card"]


def generate_orders(
    output_dir: Path = Path("data/raw"),
    rows: int = 10000,
    seed: Optional[int] = None,
    run_date: Optional[date] = None,
) -> pd.DataFrame:
    try:
        if rows <= 0:
            raise ValueError("rows must be a positive integer")

        dataset_date = run_date or date.today()
        rng = random.Random(seed)
        fake = Faker()
        if seed is not None:
            fake.seed_instance(seed)

        customers = [
            (f"CUST-{customer_number:06d}", fake.name())
            for customer_number in range(1, min(rows, 1000) + 1)
        ]
        cities = [fake.city() for _ in range(30)]
        day_start = datetime.combine(dataset_date, time.min)
        data = []

        for order_number in range(1, rows + 1):
            customer_id, customer_name = rng.choice(customers)
            product_number = rng.randrange(len(PRODUCTS))
            product_name, category, min_price, max_price = PRODUCTS[product_number]
            quantity = rng.randint(1, 5)
            unit_price = round(rng.uniform(min_price, max_price), 2)

            data.append(
                {
                    "order_id": f"ORD-{dataset_date:%Y%m%d}-{order_number:06d}",
                    "customer_id": customer_id,
                    "customer_name": customer_name,
                    "product_id": f"PROD-{product_number + 1:04d}",
                    "product_name": product_name,
                    "category": category,
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "order_amount": round(quantity * unit_price, 2),
                    "payment_method": rng.choice(PAYMENT_METHODS),
                    "city": rng.choice(cities),
                    "order_timestamp": day_start
                    + timedelta(seconds=rng.randrange(24 * 60 * 60)),
                }
            )

        frame = pd.DataFrame(data, columns=ORDER_COLUMNS)
        output_path = output_dir / dataset_date.isoformat() / "orders.csv"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_csv(output_path, index=False)
        LOGGER.info("Generated %s orders at %s", rows, output_path)
        return frame
    except Exception:
        LOGGER.exception("Failed to generate retail orders")
        raise


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Generate synthetic retail orders")
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()
    generate_orders(args.output_dir, args.rows, args.seed)
