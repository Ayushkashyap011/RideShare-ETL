"""Transform stage: derive trip metrics with DataFrames and run SQL aggregations."""

from __future__ import annotations

import logging
import sqlite3

import numpy as np
import pandas as pd

from src.config import PAYMENT_TYPE_MAP, log_stage


def add_derived_columns(
    trips_df: pd.DataFrame,
    logger: logging.Logger | None = None,
) -> pd.DataFrame:
    """Derive duration, speed, hour, day-of-week, weekend flag, and pickup date."""
    log = logger or logging.getLogger("ridestream.transform")
    df = trips_df.copy()

    duration_seconds = (
        df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]
    ).dt.total_seconds()
    df["trip_duration_minutes"] = (duration_seconds / 60.0).round(2)

    # Guard against division by zero on 0-second trips
    duration_hours = duration_seconds / 3600.0
    df["avg_speed_mph"] = np.where(
        duration_hours > 0,
        (df["trip_distance"] / duration_hours).round(2),
        0.0,
    )

    df["pickup_hour"] = df["tpep_pickup_datetime"].dt.hour.astype("int64")
    df["pickup_day_num"] = df["tpep_pickup_datetime"].dt.dayofweek.astype("int64")
    df["pickup_day_of_week"] = df["tpep_pickup_datetime"].dt.day_name().astype("string")
    df["is_weekend"] = df["pickup_day_num"].isin([5, 6]).astype("int64")
    df["pickup_date"] = df["tpep_pickup_datetime"].dt.strftime("%Y-%m-%d").astype("string")

    log.info("Derived columns added: duration, avg_speed_mph, pickup_hour, day_of_week, is_weekend, pickup_date")
    return df


def compute_aggregations(
    transformed_df: pd.DataFrame,
    zones_df: pd.DataFrame,
    logger: logging.Logger | None = None,
) -> dict[str, pd.DataFrame]:
    """Compute summary aggregations using both Pandas DataFrames and SQLite SQL."""
    log = logger or logging.getLogger("ridestream.transform")

    # 1. DataFrame API aggregation: trips and revenue per pickup hour
    by_hour_df = (
        transformed_df.groupby("pickup_hour", as_index=False)
        .agg(
            trip_count=("total_amount", "count"),
            total_revenue=("total_amount", "sum"),
            avg_fare=("fare_amount", "mean"),
        )
        .sort_values("pickup_hour")
        .reset_index(drop=True)
    )
    by_hour_df["total_revenue"] = by_hour_df["total_revenue"].round(2)
    by_hour_df["avg_fare"] = by_hour_df["avg_fare"].round(2)

    # 2. SQL aggregations via in-memory SQLite (borough and payment type)
    payment_lookup = pd.DataFrame(
        [
            {"payment_type_id": k, "payment_name": v}
            for k, v in PAYMENT_TYPE_MAP.items()
        ]
    )
    sql_cols = transformed_df[
        ["PULocationID", "payment_type", "fare_amount", "total_amount", "trip_distance"]
    ]

    with sqlite3.connect(":memory:") as conn:
        sql_cols.to_sql("trips_stage", conn, index=False, if_exists="replace")
        zones_df[["LocationID", "Borough"]].to_sql(
            "zones_stage", conn, index=False, if_exists="replace"
        )
        payment_lookup.to_sql("payment_stage", conn, index=False, if_exists="replace")

        by_borough_df = pd.read_sql_query(
            """
            SELECT
                z.Borough AS borough,
                COUNT(*) AS trip_count,
                ROUND(SUM(t.total_amount), 2) AS total_revenue,
                ROUND(AVG(t.fare_amount), 2) AS avg_fare
            FROM trips_stage t
            JOIN zones_stage z ON t.PULocationID = z.LocationID
            GROUP BY z.Borough
            ORDER BY total_revenue DESC
            """,
            conn,
        )

        by_payment_df = pd.read_sql_query(
            """
            SELECT
                t.payment_type AS payment_type_id,
                COALESCE(p.payment_name, 'Other') AS payment_name,
                COUNT(*) AS trip_count,
                ROUND(SUM(t.total_amount), 2) AS total_revenue,
                ROUND(AVG(t.fare_amount), 2) AS avg_fare
            FROM trips_stage t
            LEFT JOIN payment_stage p ON t.payment_type = p.payment_type_id
            GROUP BY t.payment_type, p.payment_name
            ORDER BY trip_count DESC
            """,
            conn,
        )

    log.info(
        "Computed aggregations: %d hours, %d boroughs, %d payment types",
        len(by_hour_df),
        len(by_borough_df),
        len(by_payment_df),
    )
    return {
        "by_hour": by_hour_df,
        "by_borough": by_borough_df,
        "by_payment_type": by_payment_df,
    }


def transform_trips(
    cleaned_df: pd.DataFrame,
    zones_df: pd.DataFrame,
    logger: logging.Logger | None = None,
) -> tuple[pd.DataFrame, dict[str, pd.DataFrame]]:
    """Run full transform stage: derived columns + analytical aggregations."""
    log = logger or logging.getLogger("ridestream.transform")
    with log_stage(log, "Transform Trips"):
        transformed_df = add_derived_columns(cleaned_df, logger=log)
        aggs = compute_aggregations(transformed_df, zones_df, logger=log)
        return transformed_df, aggs
