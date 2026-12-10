"""Tests for the read-only FastAPI analytics endpoints."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api.main import app
from src.clean import clean_trips, clean_zones
from src.extract import extract_trips, extract_zones
from src.load import load_sqlite_warehouse
from src.model import build_star_schema
from src.transform import transform_trips


@pytest.fixture()
def test_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """Populate a temporary SQLite warehouse and point FastAPI to it."""
    zones_csv = tmp_path / "zones.csv"
    pd.DataFrame(
        [
            {"LocationID": 132, "Borough": "Queens", "Zone": "JFK Airport", "service_zone": "Airports"},
            {"LocationID": 161, "Borough": "Manhattan", "Zone": "Midtown Center", "service_zone": "Yellow Zone"},
        ]
    ).to_csv(zones_csv, index=False)

    trips_csv = tmp_path / "trips.csv"
    pd.DataFrame(
        [
            {
                "VendorID": 2,
                "tpep_pickup_datetime": "2024-01-10 08:00:00",
                "tpep_dropoff_datetime": "2024-01-10 08:20:00",
                "passenger_count": 1.0,
                "trip_distance": 4.0,
                "RatecodeID": 1.0,
                "store_and_fwd_flag": "N",
                "PULocationID": 161,
                "DOLocationID": 132,
                "payment_type": 1,
                "fare_amount": 20.0,
                "extra": 0.0,
                "mta_tax": 0.5,
                "tip_amount": 4.0,
                "tolls_amount": 0.0,
                "improvement_surcharge": 1.0,
                "total_amount": 25.5,
                "congestion_surcharge": 2.5,
                "Airport_fee": 0.0,
            },
            {
                "VendorID": 2,
                "tpep_pickup_datetime": "2024-01-10 09:00:00",
                "tpep_dropoff_datetime": "2024-01-10 09:30:00",
                "passenger_count": 2.0,
                "trip_distance": 12.0,
                "RatecodeID": 1.0,
                "store_and_fwd_flag": "N",
                "PULocationID": 132,
                "DOLocationID": 161,
                "payment_type": 2,
                "fare_amount": 50.0,
                "extra": 0.0,
                "mta_tax": 0.5,
                "tip_amount": 0.0,
                "tolls_amount": 0.0,
                "improvement_surcharge": 1.0,
                "total_amount": 51.5,
                "congestion_surcharge": 0.0,
                "Airport_fee": 0.0,
            },
        ]
    ).to_csv(trips_csv, index=False)

    zones_df = clean_zones(extract_zones(zones_csv))
    cleaned_df, _ = clean_trips(extract_trips(trips_csv), valid_zone_ids=set(zones_df["LocationID"].tolist()))
    transformed_df, _ = transform_trips(cleaned_df, zones_df)
    tables = build_star_schema(transformed_df, zones_df)

    db_path = tmp_path / "api_test.db"
    load_sqlite_warehouse(tables, db_path=db_path)
    monkeypatch.setenv("RIDESTREAM_DB_PATH", str(db_path))
    return TestClient(app)


def test_health_and_summary(test_client: TestClient) -> None:
    health = test_client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["fact_trips_count"] == 2

    summary = test_client.get("/trips/summary")
    assert summary.status_code == 200
    data = summary.json()
    assert data["total_trips"] == 2
    assert data["total_revenue"] == 77.0
    assert data["average_fare"] == 35.0
    assert data["average_distance"] == 8.0


def test_revenue_and_top_zones(test_client: TestClient) -> None:
    by_hour = test_client.get("/revenue/by-hour")
    assert by_hour.status_code == 200
    assert [row["pickup_hour"] for row in by_hour.json()] == [8, 9]

    by_borough = test_client.get("/revenue/by-borough")
    assert by_borough.status_code == 200
    assert by_borough.json()[0]["borough"] == "Queens"

    top_zones = test_client.get("/zones/top?limit=1")
    assert top_zones.status_code == 200
    assert len(top_zones.json()) == 1
    assert top_zones.json()[0]["zone_name"] == "JFK Airport"
