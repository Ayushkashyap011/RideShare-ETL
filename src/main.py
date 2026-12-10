"""Main ETL pipeline entry point for RideStream ETL.

Run from repository root:
    python -m src.main
"""

from __future__ import annotations

import time

from src.clean import clean_trips, clean_zones
from src.config import PARQUET_DIR, TAXI_CSV_PATH, WAREHOUSE_DB_PATH, ZONE_CSV_PATH, setup_logging
from src.extract import extract_trips, extract_zones
from src.load import load_sqlite_warehouse, write_parquet_tables
from src.model import build_star_schema
from src.quality_checks import run_quality_checks
from src.transform import transform_trips


def run_pipeline() -> None:
    """Execute extract, clean, transform, model, load, and quality checks end-to-end."""
    logger = setup_logging()
    pipeline_start = time.perf_counter()
    logger.info("Starting RideStream ETL pipeline")

    # 1. Extract
    raw_zones_df = extract_zones(csv_path=ZONE_CSV_PATH, logger=logger)
    raw_trips_df = extract_trips(csv_path=TAXI_CSV_PATH, logger=logger)

    # 2. Clean
    zones_df = clean_zones(raw_zones_df, logger=logger)
    valid_zone_ids = set(zones_df["LocationID"].tolist())
    cleaned_trips_df, cleaning_stats = clean_trips(
        raw_trips_df, valid_zone_ids=valid_zone_ids, logger=logger
    )

    # 3. Transform
    transformed_df, aggregations = transform_trips(cleaned_trips_df, zones_df, logger=logger)
    logger.info(
        "Top borough by revenue: %s ($%.2f across %d trips)",
        aggregations["by_borough"].iloc[0]["borough"],
        aggregations["by_borough"].iloc[0]["total_revenue"],
        aggregations["by_borough"].iloc[0]["trip_count"],
    )

    # 4. Model (Star Schema)
    tables = build_star_schema(transformed_df, zones_df, logger=logger)

    # 5. Load (Parquet + SQLite)
    write_parquet_tables(tables, parquet_dir=PARQUET_DIR, logger=logger)
    load_sqlite_warehouse(tables, db_path=WAREHOUSE_DB_PATH, logger=logger)

    # 6. Data Quality Checks
    run_quality_checks(db_path=WAREHOUSE_DB_PATH, parquet_dir=PARQUET_DIR, logger=logger)

    total_elapsed = time.perf_counter() - pipeline_start
    logger.info(
        "RideStream ETL finished successfully in %.2fs (raw=%d, cleaned=%d)",
        total_elapsed,
        cleaning_stats.raw_rows,
        cleaning_stats.cleaned_rows,
    )


if __name__ == "__main__":
    run_pipeline()
