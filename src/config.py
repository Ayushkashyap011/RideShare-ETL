"""RideStream ETL configuration, paths, constants, and logging utilities."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

# Project root: ridestream-etl/
BASE_DIR = Path(__file__).resolve().parent.parent

# Data directories
DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
PARQUET_DIR = PROCESSED_DATA_DIR / "parquet"

# SQL and database paths
SQL_DIR = BASE_DIR / "sql"
SCHEMA_SQL_PATH = SQL_DIR / "schema.sql"
WAREHOUSE_DB_PATH = BASE_DIR / "warehouse.db"

# Input dataset settings (January 2024 NYC Yellow Taxi)
TARGET_YEAR = 2024
TARGET_MONTH = 1
TAXI_DATA_FILENAME = f"yellow_tripdata_{TARGET_YEAR:04d}-{TARGET_MONTH:02d}.csv"
ZONE_LOOKUP_FILENAME = "taxi_zone_lookup.csv"

TAXI_CSV_PATH = RAW_DATA_DIR / TAXI_DATA_FILENAME
ZONE_CSV_PATH = RAW_DATA_DIR / ZONE_LOOKUP_FILENAME

# TLC download URLs
TLC_PARQUET_URL = (
    f"https://d37ci6vzurychx.cloudfront.net/trip-data/"
    f"yellow_tripdata_{TARGET_YEAR:04d}-{TARGET_MONTH:02d}.parquet"
)
TLC_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Cleaning thresholds
MIN_PASSENGERS = 1
MAX_PASSENGERS = 6
MAX_REASONABLE_FARE = 5000.0
MAX_REASONABLE_DISTANCE = 500.0

# Loader settings
SQLITE_CHUNK_SIZE = 50_000

# Official NYC TLC payment_type lookup
PAYMENT_TYPE_MAP: dict[int, str] = {
    0: "Flex Fare trip",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}


def setup_logging(level: int = logging.INFO) -> logging.Logger:
    """Configure root logging with a clean timestamped format."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )
    return logging.getLogger("ridestream")


@contextmanager
def log_stage(logger: logging.Logger, stage_name: str) -> Iterator[None]:
    """Log start, completion, and elapsed duration for a pipeline stage."""
    logger.info("=== [%s] Started ===", stage_name)
    start = time.perf_counter()
    try:
        yield
    finally:
        elapsed = time.perf_counter() - start
        logger.info("=== [%s] Finished in %.2fs ===", stage_name, elapsed)
