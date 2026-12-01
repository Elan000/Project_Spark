import argparse
import logging
import re
import sys
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, isnan, trim, try_to_timestamp, when


LOGGER = logging.getLogger(__name__)
REQUIRED_COLUMNS = {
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
}
REQUIRED_TEXT_COLUMNS = [
    "order_id",
    "customer_id",
    "customer_name",
    "product_id",
    "product_name",
    "category",
    "payment_method",
    "city",
]


def create_spark_session(app_name: str = "RetailSilverProcessing") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def standardize_column_names(frame: DataFrame) -> DataFrame:
    standardized = [
        re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")
        for name in frame.columns
    ]
    if len(standardized) != len(set(standardized)):
        raise ValueError("Column names collide after standardization")

    for original, normalized in zip(frame.columns, standardized):
        if original != normalized:
            frame = frame.withColumnRenamed(original, normalized)
    return frame


def clean_orders(frame: DataFrame) -> DataFrame:
    frame = standardize_column_names(frame)
    missing_columns = REQUIRED_COLUMNS.difference(frame.columns)
    if missing_columns:
        raise ValueError(f"Missing required columns: {sorted(missing_columns)}")

    for name in REQUIRED_TEXT_COLUMNS:
        frame = frame.withColumn(
            name,
            when(trim(col(name)) == "", None).otherwise(trim(col(name))),
        )

    frame = (
        frame.withColumn("quantity", col("quantity").cast("double"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .withColumn("order_amount", col("order_amount").cast("double"))
        .withColumn("order_timestamp", try_to_timestamp(col("order_timestamp")))
        .dropna(subset=sorted(REQUIRED_COLUMNS))
        .filter(
            (col("quantity") > 0)
            & (col("order_amount") > 0)
            & (col("unit_price") >= 0)
            & ~isnan(col("quantity"))
            & ~isnan(col("order_amount"))
            & ~isnan(col("unit_price"))
        )
        .dropDuplicates(["order_id"])
        .withColumn("gross_amount", col("quantity") * col("unit_price"))
        .withColumn("net_amount", col("order_amount"))
    )
    return frame


def process_silver(
    source: Path,
    destination: Path = Path("data/silver/orders"),
    spark: Optional[SparkSession] = None,
) -> Path:
    session = spark
    owns_session = session is None

    try:
        if session is None:
            session = create_spark_session()

        LOGGER.info("Reading bronze data from %s", source)
        frame = (
            session.read.option("recursiveFileLookup", "true")
            .parquet(str(source))
        )
        clean_frame = clean_orders(frame)
        destination.parent.mkdir(parents=True, exist_ok=True)
        clean_frame.write.mode("overwrite").parquet(str(destination))
        LOGGER.info("Wrote cleaned silver data to %s", destination)
        return destination
    except Exception:
        LOGGER.exception("Silver processing failed")
        raise
    finally:
        if owns_session and session is not None:
            session.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Clean and standardize bronze orders")
    parser.add_argument("--source", type=Path, default=Path("data/bronze/orders"))
    parser.add_argument(
        "--destination",
        type=Path,
        default=Path("data/silver/orders"),
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        process_silver(args.source, args.destination)
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
