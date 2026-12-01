import argparse
import csv
import hashlib
import logging
import os
import re
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, lit


LOGGER = logging.getLogger(__name__)
METADATA_COLUMNS = ["source_path", "file_hash", "processed_at", "output_path"]
RESERVED_COLUMNS = {"ingestion_timestamp", "source_file", "source_path", "source_hash"}


def find_csv_files(raw_directory: Path) -> List[Path]:
    if not raw_directory.exists():
        raise FileNotFoundError(f"Raw data directory does not exist: {raw_directory}")
    if not raw_directory.is_dir():
        raise NotADirectoryError(f"Raw data path is not a directory: {raw_directory}")

    csv_files = sorted(
        path
        for path in raw_directory.rglob("*")
        if path.is_file() and path.suffix.lower() == ".csv"
    )
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {raw_directory}")
    return csv_files


def find_latest_csv(raw_directory: Path) -> Path:
    return max(find_csv_files(raw_directory), key=lambda path: path.stat().st_mtime)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_processed_files(metadata_path: Path) -> Dict[Tuple[str, str], Dict[str, str]]:
    if not metadata_path.exists():
        return {}

    with metadata_path.open("r", newline="", encoding="utf-8") as metadata_file:
        reader = csv.DictReader(metadata_file)
        if reader.fieldnames != METADATA_COLUMNS:
            raise ValueError(
                f"Invalid metadata columns in {metadata_path}; "
                f"expected {METADATA_COLUMNS}"
            )
        records = {}
        for row in reader:
            key = (row["source_path"], row["file_hash"])
            records[key] = row
        return records


def write_processed_files(
    metadata_path: Path,
    records: Dict[Tuple[str, str], Dict[str, str]],
) -> None:
    metadata_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            newline="",
            encoding="utf-8",
            dir=metadata_path.parent,
            prefix=f".{metadata_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            writer = csv.DictWriter(temporary_file, fieldnames=METADATA_COLUMNS)
            writer.writeheader()
            writer.writerows(records.values())
            temporary_file.flush()
            os.fsync(temporary_file.fileno())
        os.replace(temporary_path, metadata_path)
    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise


def create_spark_session(app_name: str = "RetailBronzeIngestion") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def standardize_column_names(frame: DataFrame) -> DataFrame:
    standardized = [
        re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")
        for name in frame.columns
    ]
    if len(standardized) != len(set(standardized)):
        raise ValueError("CSV column names collide after standardization")

    for original, normalized in zip(frame.columns, standardized):
        if original != normalized:
            frame = frame.withColumnRenamed(original, normalized)
    return frame


def ingest_bronze(
    source_directory: Path = Path("data/raw"),
    destination: Path = Path("data/bronze/orders"),
    spark: Optional[SparkSession] = None,
    metadata_path: Optional[Path] = None,
) -> Path:
    session = spark
    owns_session = session is None
    metadata_file = metadata_path or destination.parent / "processed_files.csv"

    try:
        csv_files = find_csv_files(source_directory)
        processed_records = read_processed_files(metadata_file)
        new_files: List[Tuple[Path, str, str, str]] = []

        for source_file in csv_files:
            source_path = source_file.relative_to(source_directory).as_posix()
            content_hash = file_sha256(source_file)
            key = (source_path, content_hash)
            batch_id = hashlib.sha256(
                f"{source_path}\0{content_hash}".encode("utf-8")
            ).hexdigest()
            output_path = destination / f"batch_{batch_id}"
            existing_record = processed_records.get(key)
            if existing_record is not None:
                existing_output = Path(existing_record["output_path"])
                if (existing_output / "_SUCCESS").is_file():
                    LOGGER.info("Skipping previously processed file: %s", source_path)
                    continue
                if (output_path / "_SUCCESS").is_file():
                    LOGGER.info(
                        "Recovering metadata for completed Bronze batch: %s",
                        source_path,
                    )
                    existing_record["output_path"] = str(output_path.resolve())
                    write_processed_files(metadata_file, processed_records)
                    continue
                raise FileNotFoundError(
                    f"Metadata marks {source_path} as processed, but its "
                    f"Bronze output is missing: {existing_output}"
                )

            new_files.append(
                (source_file, source_path, content_hash, str(output_path.resolve()))
            )

        if not new_files:
            LOGGER.info("No unprocessed CSV files found.")
            return destination

        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists() and not destination.is_dir():
            raise NotADirectoryError(
                f"Bronze batch destination must be a directory: {destination}"
            )

        for source_file, source_path, content_hash, output_path_string in new_files:
            output_path = Path(output_path_string)
            success_marker = output_path / "_SUCCESS"

            if not success_marker.is_file():
                if output_path.exists():
                    is_managed_batch = (
                        output_path.parent.resolve() == destination.resolve()
                        and output_path.name.startswith("batch_")
                    )
                    if not is_managed_batch:
                        raise ValueError(f"Refusing to replace unmanaged output: {output_path}")
                    shutil.rmtree(output_path)

                if session is None:
                    session = create_spark_session()

                LOGGER.info("Ingesting new raw CSV: %s", source_path)
                frame: DataFrame = (
                    session.read.option("header", "true")
                    .option("inferSchema", "false")
                    .csv(str(source_file))
                )
                frame = standardize_column_names(frame)
                conflicting_columns = RESERVED_COLUMNS.intersection(frame.columns)
                if conflicting_columns:
                    raise ValueError(
                        "Raw CSV contains reserved ingestion columns: "
                        f"{sorted(conflicting_columns)}"
                    )
                frame = (
                    frame.withColumn("ingestion_timestamp", current_timestamp())
                    .withColumn("source_file", lit(source_file.name))
                    .withColumn("source_path", lit(source_path))
                    .withColumn("source_hash", lit(content_hash))
                )
                frame.write.mode("overwrite").parquet(str(output_path))
                if not success_marker.is_file():
                    raise RuntimeError(
                        f"Spark did not create its success marker for {output_path}"
                    )
                LOGGER.info("Wrote Bronze batch to %s", output_path)
            else:
                LOGGER.info(
                    "Recovering metadata for completed Bronze batch: %s",
                    source_path,
                )

            key = (source_path, content_hash)
            processed_records[key] = {
                "source_path": source_path,
                "file_hash": content_hash,
                "processed_at": datetime.now(timezone.utc).isoformat(),
                "output_path": str(output_path),
            }
            write_processed_files(metadata_file, processed_records)

        LOGGER.info("Processed %s new CSV file(s).", len(new_files))
        return destination
    except Exception:
        LOGGER.exception("Bronze ingestion failed")
        raise
    finally:
        if owns_session and session is not None:
            session.stop()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Incrementally ingest unprocessed raw CSV files into Bronze"
    )
    parser.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    parser.add_argument(
        "--destination",
        type=Path,
        default=Path("data/bronze/orders"),
    )
    parser.add_argument(
        "--metadata",
        type=Path,
        default=Path("data/bronze/processed_files.csv"),
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        ingest_bronze(
            args.source_dir,
            args.destination,
            metadata_path=args.metadata,
        )
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
