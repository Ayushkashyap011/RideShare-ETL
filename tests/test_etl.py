"""Unit and integration tests for the RideStream ETL pipeline."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from src.clean import clean_trips, clean_zones
from src.extract import extract_trips, extract_zones
from src.load import load_sqlite_warehouse, write_parquet_tables
from src.model import build_star_schema
from src.quality_checks import run_quality_checks
from src.transform import transform_trips


@pytest.fixture()
def sample_raw_files(tmp_path: Path) -> tuple[Path, Path]:
    """Create tiny synthetic raw CSVs covering valid rows, duplicates, and invalid cases."""
    zones_csv = tmp_path / "taxi_zone_lookup.csv"
    zones_df = pd.DataFrame(
        [
            {"LocationID": 132, "Borough": "Queens", "Zone": "JFK Airport", "service_zone": "Airports"},
            {"LocationID": 161, "Borough": "Manhattan", "Zone": "Midtown Center", "service_zone": "Yellow Zone"},
        ]
    )
    zones_df.to_csv(zones_csv, index=False)

    base_row = {
        "VendorID": 2,
        "tpep_pickup_datetime": "2024-01-15 10:00:00",
        "tpep_dropoff_datetime": "2024-01-15 10:30:00",
        "passenger_count": 1.0,
        "trip_distance": 10.0,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 132,
        "payment_type": 1,
        "fare_amount": 30.0,
        "extra": 0.0,
        "mta_tax": 0.5,
        "tip_amount": 5.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 36.5,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }

    rows = [
        base_row,  # valid (weekday, 10:00, 30 min, 20 mph)
        dict(base_row),  # exact duplicate -> removed
        {**base_row, "tpep_pickup_datetime": "2024-01-20 14:00:00", "tpep_dropoff_datetime": "2024-01-20 14:15:00", "trip_distance": 5.0, "PULocationID": 132, "DOLocationID": 161, "payment_type": 2, "fare_amount": 20.0, "tip_amount": 0.0, "total_amount": 20.5},  # valid weekend
        {**base_row, "tpep_pickup_datetime": None},  # null timestamp -> removed
        {**base_row, "passenger_count": 0.0},  # passenger_count < 1 -> removed
        {**base_row, "fare_amount": -5.0, "total_amount": -5.0},  # negative fare -> removed
        {**base_row, "trip_distance": 0.0},  # non-positive distance -> removed
        {**base_row, "tpep_dropoff_datetime": "2024-01-15 09:50:00"},  # dropoff before pickup -> removed
        {**base_row, "tpep_pickup_datetime": "2023-12-31 23:55:00"},  # outside month -> removed
    ]
    trips_csv = tmp_path / "yellow_tripdata_2024-01.csv"
    pd.DataFrame(rows).to_csv(trips_csv, index=False)
    return trips_csv, zones_csv


def test_clean_rules_and_derived_columns(sample_raw_files: tuple[Path, Path]) -> None:
    """Verify explicit extraction, each cleaning rule count, and derived column values."""
    trips_csv, zones_csv = sample_raw_files
    zones_df = clean_zones(extract_zones(zones_csv))
    raw_trips = extract_trips(trips_csv)

    cleaned_df, stats = clean_trips(raw_trips, valid_zone_ids=set(zones_df["LocationID"].tolist()))

    assert stats.raw_rows == 9
    assert stats.removed_null_timestamps == 1
    assert stats.removed_duplicates == 1
    assert stats.removed_invalid_passenger_count == 1
    assert stats.removed_negative_fares == 1
    assert stats.removed_non_positive_distance == 1
    assert stats.removed_dropoff_before_pickup == 1
    assert stats.removed_out_of_month_timestamps == 1
    assert stats.cleaned_rows == 2

    transformed_df, aggs = transform_trips(cleaned_df, zones_df)
    assert transformed_df.loc[0, "trip_duration_minutes"] == 30.0
    assert transformed_df.loc[0, "avg_speed_mph"] == 20.0
    assert transformed_df.loc[0, "is_weekend"] == 0  # 2024-01-15 is Monday
    assert transformed_df.loc[1, "is_weekend"] == 1  # 2024-01-20 is Saturday
    assert set(aggs.keys()) == {"by_hour", "by_borough", "by_payment_type"}


def test_idempotent_load_and_quality_checks(
    sample_raw_files: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    """Verify Parquet + SQLite load is idempotent and passes all data quality checks."""
    trips_csv, zones_csv = sample_raw_files
    zones_df = clean_zones(extract_zones(zones_csv))
    cleaned_df, _ = clean_trips(extract_trips(trips_csv), valid_zone_ids=set(zones_df["LocationID"].tolist()))
    transformed_df, _ = transform_trips(cleaned_df, zones_df)
    tables = build_star_schema(transformed_df, zones_df)

    parquet_dir = tmp_path / "parquet"
    db_path = tmp_path / "test_warehouse.db"

    # Run load twice to confirm idempotency (no duplicate rows)
    for _ in range(2):
        write_parquet_tables(tables, parquet_dir=parquet_dir)
        load_sqlite_warehouse(tables, db_path=db_path)

    results = run_quality_checks(db_path=db_path, parquet_dir=parquet_dir)
    assert all(r.passed for r in results)

    with sqlite3.connect(db_path) as conn:
        fact_count = conn.execute("SELECT COUNT(*) FROM fact_trips;").fetchone()[0]
    assert fact_count == 2
