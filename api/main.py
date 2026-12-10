"""Read-only FastAPI service querying the RideStream SQLite star-schema warehouse."""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from src.config import WAREHOUSE_DB_PATH


# ---------------------------------------------------------------------------
# Pydantic response models (rendered automatically in /docs)
# ---------------------------------------------------------------------------


class HealthResponse(BaseModel):
    status: str = Field(..., examples=["ok"])
    database: str
    fact_trips_count: int


class TripsSummaryResponse(BaseModel):
    total_trips: int
    total_revenue: float
    average_fare: float
    average_distance: float


class HourlyRevenueItem(BaseModel):
    pickup_hour: int
    trip_count: int
    total_revenue: float
    average_fare: float


class BoroughRevenueItem(BaseModel):
    borough: str
    trip_count: int
    total_revenue: float
    average_fare: float


class TopZoneItem(BaseModel):
    zone_id: int
    borough: str
    zone_name: str
    trip_count: int
    total_revenue: float
    average_fare: float


# ---------------------------------------------------------------------------
# FastAPI app & database helper
# ---------------------------------------------------------------------------

app = FastAPI(
    title="RideStream ETL API",
    description="Read-only analytics API backed by the RideStream SQLite star-schema warehouse.",
    version="1.0.0",
)


def _get_db_path() -> Path:
    """Resolve SQLite database path (supports RIDESTREAM_DB_PATH override for testing)."""
    override = os.environ.get("RIDESTREAM_DB_PATH")
    return Path(override) if override else WAREHOUSE_DB_PATH


@contextmanager
def get_db_connection() -> Iterator[sqlite3.Connection]:
    """Open a read-only sqlite3 connection with Row factory."""
    db_path = _get_db_path()
    if not db_path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Warehouse database not found at {db_path}. Run `python -m src.main` first.",
        )
    # Connect using URI mode=ro so API endpoints strictly perform read-only queries
    conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health_check() -> HealthResponse:
    """Verify API availability and warehouse row count."""
    with get_db_connection() as conn:
        count = conn.execute("SELECT COUNT(*) AS cnt FROM fact_trips;").fetchone()["cnt"]
    return HealthResponse(
        status="ok",
        database=_get_db_path().name,
        fact_trips_count=int(count),
    )


@app.get("/trips/summary", response_model=TripsSummaryResponse, tags=["Analytics"])
def get_trips_summary() -> TripsSummaryResponse:
    """Return overall trip count, total revenue, average fare, and average distance."""
    with get_db_connection() as conn:
        row = conn.execute(
            """
            SELECT
                COUNT(*) AS total_trips,
                ROUND(COALESCE(SUM(total_amount), 0), 2) AS total_revenue,
                ROUND(COALESCE(AVG(fare_amount), 0), 2) AS average_fare,
                ROUND(COALESCE(AVG(trip_distance), 0), 2) AS average_distance
            FROM fact_trips;
            """
        ).fetchone()
    return TripsSummaryResponse(**dict(row))


@app.get("/revenue/by-hour", response_model=list[HourlyRevenueItem], tags=["Analytics"])
def get_revenue_by_hour() -> list[HourlyRevenueItem]:
    """Return trip counts and revenue grouped by pickup hour (0-23)."""
    with get_db_connection() as conn:
        rows = conn.execute(
            """
            SELECT
                d.hour AS pickup_hour,
                COUNT(*) AS trip_count,
                ROUND(SUM(f.total_amount), 2) AS total_revenue,
                ROUND(AVG(f.fare_amount), 2) AS average_fare
            FROM fact_trips f
            JOIN dim_datetime d ON f.datetime_key = d.datetime_key
            GROUP BY d.hour
            ORDER BY d.hour ASC;
            """
        ).fetchall()
    return [HourlyRevenueItem(**dict(row)) for row in rows]


@app.get("/revenue/by-borough", response_model=list[BoroughRevenueItem], tags=["Analytics"])
def get_revenue_by_borough() -> list[BoroughRevenueItem]:
    """Return trip counts and revenue grouped by pickup borough."""
    with get_db_connection() as conn:
        rows = conn.execute(
            """
            SELECT
                borough,
                SUM(trip_count) AS trip_count,
                ROUND(SUM(total_revenue), 2) AS total_revenue,
                ROUND(SUM(avg_fare * trip_count) / SUM(trip_count), 2) AS average_fare
            FROM agg_hourly_borough_revenue
            GROUP BY borough
            ORDER BY total_revenue DESC;
            """
        ).fetchall()
    return [BoroughRevenueItem(**dict(row)) for row in rows]


@app.get("/zones/top", response_model=list[TopZoneItem], tags=["Analytics"])
def get_top_zones(
    limit: int = Query(default=10, ge=1, le=100, description="Number of top zones to return"),
) -> list[TopZoneItem]:
    """Return top pickup zones ordered by total revenue."""
    with get_db_connection() as conn:
        rows = conn.execute(
            """
            SELECT
                z.zone_id,
                z.borough,
                z.zone_name,
                COUNT(*) AS trip_count,
                ROUND(SUM(f.total_amount), 2) AS total_revenue,
                ROUND(AVG(f.fare_amount), 2) AS average_fare
            FROM fact_trips f
            JOIN dim_zone z ON f.pickup_zone_id = z.zone_id
            GROUP BY z.zone_id, z.borough, z.zone_name
            ORDER BY total_revenue DESC
            LIMIT ?;
            """,
            (limit,),
        ).fetchall()
    return [TopZoneItem(**dict(row)) for row in rows]
