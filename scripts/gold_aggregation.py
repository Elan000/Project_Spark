import argparse
import logging
import sys
from pathlib import Path
from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    dense_rank,
    desc,
    row_number,
    sum,
    to_date,
)
from pyspark.sql.window import Window


LOGGER = logging.getLogger(__name__)
GOLD_TABLE_NAMES = {
    "daily_sales": "gold_daily_sales",
    "city_revenue": "gold_city_revenue",
    "top_products": "gold_top_products",
    "customer_metrics": "gold_customer_metrics",
}
REQUIRED_COLUMNS = {
    "order_id",
    "order_timestamp",
    "city",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "order_amount",
    "customer_id",
    "customer_name",
}


def create_spark_session(app_name: str = "RetailGoldAggregation") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def build_gold_aggregations(frame: DataFrame) -> Dict[str, DataFrame]:
    missing_columns = REQUIRED_COLUMNS.difference(frame.columns)
    if missing_columns:
        raise ValueError(f"Missing required silver columns: {sorted(missing_columns)}")

    orders = frame.withColumn("order_date", to_date(col("order_timestamp")))

    daily_sales = orders.groupBy("order_date").agg(
        count("order_id").alias("order_count"),
        sum("quantity").alias("units_sold"),
        sum("order_amount").alias("net_revenue"),
    )

    city_revenue = orders.groupBy("city").agg(
        count("order_id").alias("order_count"),
        sum("order_amount").alias("total_revenue"),
    )

    product_totals = orders.groupBy(
        "product_id", "product_name", "category"
    ).agg(
        count("order_id").alias("order_count"),
        sum("quantity").alias("units_sold"),
        sum("order_amount").alias("total_revenue"),
    )
    product_window = Window.partitionBy("category").orderBy(
        desc("total_revenue"), desc("units_sold"), col("product_id")
    )
    top_products = (
        product_totals.withColumn("product_rank", row_number().over(product_window))
        .filter(col("product_rank") <= 10)
    )

    customer_totals = orders.groupBy("customer_id", "customer_name").agg(
        count("order_id").alias("order_count"),
        sum("order_amount").alias("total_spend"),
        avg("order_amount").alias("average_order_amount"),
    )
    customer_window = Window.orderBy(desc("total_spend"), col("customer_id"))
    customer_metrics = customer_totals.withColumn(
        "spend_rank", dense_rank().over(customer_window)
    )

    return {
        "daily_sales": daily_sales,
        "city_revenue": city_revenue,
        "top_products": top_products,
        "customer_metrics": customer_metrics,
    }


def aggregate_gold(
    source: Path,
    destination: Path = Path("data/gold"),
    spark: Optional[SparkSession] = None,
) -> DataFrame:
    session = spark
    owns_session = session is None

    try:
        if session is None:
            session = create_spark_session()

        LOGGER.info("Reading silver data from %s", source)
        frame = session.read.parquet(str(source))
        aggregations = build_gold_aggregations(frame)
        output_root = (
            destination.parent
            if destination.suffix.lower() == ".parquet"
            else destination
        )
        for name, result in aggregations.items():
            output_path = output_root / GOLD_TABLE_NAMES[name]
            result.write.mode("overwrite").parquet(str(output_path))
            LOGGER.info("Wrote %s data to %s", GOLD_TABLE_NAMES[name], output_path)
        return aggregations["daily_sales"]
    except Exception:
        LOGGER.exception("Gold aggregation failed")
        raise
    finally:
        if owns_session and session is not None:
            session.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Create retail gold aggregations")
    parser.add_argument("--source", type=Path, default=Path("data/silver/orders"))
    parser.add_argument("--destination", type=Path, default=Path("data/gold"))
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        aggregate_gold(args.source, args.destination)
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
