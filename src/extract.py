"""Extract stage: read raw NYC Taxi CSV and zone lookup CSV with explicit schemas."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from src.config import TAXI_CSV_PATH, ZONE_CSV_PATH, log_stage

# Explicit schema for raw yellow taxi CSV (no type inference)
TRIPS_DTYPE: dict[str, str] = {
    "VendorID": "Int64",
    "tpep_pickup_datetime": "string",
    "tpep_dropoff_datetime": "string",
    "passenger_count": "float64",
    "trip_distance": "float64",
    "RatecodeID": "float64",
    "store_and_fwd_flag": "string",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64",
    "Airport_fee": "float64",
}

# Explicit schema for taxi zone lookup CSV
ZONES_DTYPE: dict[str, str] = {
    "LocationID": "Int64",
    "Borough": "string",
    "Zone": "string",
    "service_zone": "string",
}


def extract_trips(
    csv_path: Path = TAXI_CSV_PATH,
    logger: logging.Logger | None = None,
) -> pd.DataFrame:
    """Read raw Yellow Taxi trip CSV using an explicit column schema."""
    log = logger or logging.getLogger("ridestream.extract")
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Raw taxi CSV not found at {csv_path}. Run `python scripts/download_data.py` first."
        )

    with log_stage(log, "Extract Trips CSV"):
        df = pd.read_csv(
            csv_path,
            dtype=TRIPS_DTYPE,
            usecols=list(TRIPS_DTYPE.keys()),
        )
        log.info("Extracted %d trip rows and %d columns from %s", len(df), len(df.columns), csv_path.name)
        return df


def extract_zones(
    csv_path: Path = ZONE_CSV_PATH,
    logger: logging.Logger | None = None,
) -> pd.DataFrame:
    """Read taxi zone lookup CSV using an explicit column schema."""
    log = logger or logging.getLogger("ridestream.extract")
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Zone lookup CSV not found at {csv_path}. Run `python scripts/download_data.py` first."
        )

    with log_stage(log, "Extract Zone Lookup CSV"):
        df = pd.read_csv(
            csv_path,
            dtype=ZONES_DTYPE,
            usecols=list(ZONES_DTYPE.keys()),
        )
        log.info("Extracted %d zone rows from %s", len(df), csv_path.name)
        return df
