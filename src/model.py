"""Model stage: build star-schema dimension, fact, and aggregate tables."""

from __future__ import annotations

import logging

import pandas as pd

from src.config import PAYMENT_TYPE_MAP, log_stage


def _compute_datetime_key(dt_series: pd.Series) -> pd.Series:
    """Encode timestamp to deterministic integer key YYYYMMDDHH."""
    return (
        dt_series.dt.year * 1_000_000
        + dt_series.dt.month * 10_000
        + dt_series.dt.day * 100
        + dt_series.dt.hour
    ).astype("int64")


def build_dim_datetime(transformed_df: pd.DataFrame) -> pd.DataFrame:
    """Build dim_datetime at (date, hour) grain."""
    dt = transformed_df["tpep_pickup_datetime"]
    dim = pd.DataFrame(
        {
            "datetime_key": _compute_datetime_key(dt),
            "pickup_date": transformed_df["pickup_date"].astype("string"),
            "year": dt.dt.year.astype("int64"),
            "month": dt.dt.month.astype("int64"),
            "day": dt.dt.day.astype("int64"),
            "hour": transformed_df["pickup_hour"].astype("int64"),
            "day_of_week": transformed_df["pickup_day_num"].astype("int64"),
            "day_name": transformed_df["pickup_day_of_week"].astype("string"),
            "is_weekend": transformed_df["is_weekend"].astype("int64"),
        }
    )
    return dim.drop_duplicates(subset=["datetime_key"]).sort_values("datetime_key").reset_index(drop=True)


def build_dim_zone(zones_df: pd.DataFrame) -> pd.DataFrame:
    """Build dim_zone from cleaned taxi zone lookup."""
    dim = zones_df.rename(
        columns={
            "LocationID": "zone_id",
            "Borough": "borough",
            "Zone": "zone_name",
            "service_zone": "service_zone",
        }
    )[["zone_id", "borough", "zone_name", "service_zone"]].copy()
    return dim.sort_values("zone_id").reset_index(drop=True)


def build_dim_payment_type(transformed_df: pd.DataFrame) -> pd.DataFrame:
    """Build dim_payment_type covering official TLC codes and any observed values."""
    known_ids = set(PAYMENT_TYPE_MAP.keys())
    observed_ids = set(transformed_df["payment_type"].unique().tolist())
    all_ids = sorted(known_ids | observed_ids)

    rows = [
        {
            "payment_type_id": int(pid),
            "payment_name": PAYMENT_TYPE_MAP.get(int(pid), f"Other ({int(pid)})"),
        }
        for pid in all_ids
    ]
    return pd.DataFrame(rows)


def build_fact_trips(transformed_df: pd.DataFrame) -> pd.DataFrame:
    """Build fact_trips with surrogate trip_id and foreign keys to dimensions."""
    fact = pd.DataFrame(
        {
            "trip_id": pd.RangeIndex(start=1, stop=len(transformed_df) + 1, step=1),
            "datetime_key": _compute_datetime_key(transformed_df["tpep_pickup_datetime"]),
            "pickup_zone_id": transformed_df["PULocationID"].astype("int64"),
            "dropoff_zone_id": transformed_df["DOLocationID"].astype("int64"),
            "payment_type_id": transformed_df["payment_type"].astype("int64"),
            "pickup_date": transformed_df["pickup_date"].astype("string"),
            "passenger_count": transformed_df["passenger_count"].astype("int64"),
            "trip_distance": transformed_df["trip_distance"].round(2).astype("float64"),
            "trip_duration_minutes": transformed_df["trip_duration_minutes"].round(2).astype("float64"),
            "avg_speed_mph": transformed_df["avg_speed_mph"].round(2).astype("float64"),
            "fare_amount": transformed_df["fare_amount"].round(2).astype("float64"),
            "tip_amount": transformed_df["tip_amount"].round(2).astype("float64"),
            "total_amount": transformed_df["total_amount"].round(2).astype("float64"),
        }
    )
    return fact


def build_agg_hourly_borough_revenue(
    fact_trips_df: pd.DataFrame,
    dim_datetime_df: pd.DataFrame,
    dim_zone_df: pd.DataFrame,
) -> pd.DataFrame:
    """Build aggregate table of trips, revenue, avg fare, and avg distance per date, hour, borough."""
    joined = (
        fact_trips_df[
            ["datetime_key", "pickup_zone_id", "pickup_date", "total_amount", "fare_amount", "trip_distance"]
        ]
        .merge(dim_datetime_df[["datetime_key", "hour"]], on="datetime_key", how="left")
        .merge(
            dim_zone_df[["zone_id", "borough"]],
            left_on="pickup_zone_id",
            right_on="zone_id",
            how="left",
        )
    )
    agg = (
        joined.groupby(["pickup_date", "hour", "borough"], as_index=False)
        .agg(
            trip_count=("total_amount", "count"),
            total_revenue=("total_amount", "sum"),
            avg_fare=("fare_amount", "mean"),
            avg_distance=("trip_distance", "mean"),
        )
        .rename(columns={"hour": "pickup_hour"})
        .sort_values(["pickup_date", "pickup_hour", "borough"])
        .reset_index(drop=True)
    )
    agg["total_revenue"] = agg["total_revenue"].round(2)
    agg["avg_fare"] = agg["avg_fare"].round(2)
    agg["avg_distance"] = agg["avg_distance"].round(2)
    return agg


def build_star_schema(
    transformed_df: pd.DataFrame,
    zones_df: pd.DataFrame,
    logger: logging.Logger | None = None,
) -> dict[str, pd.DataFrame]:
    """Assemble all star-schema dimension, fact, and aggregate tables."""
    log = logger or logging.getLogger("ridestream.model")
    with log_stage(log, "Build Star Schema"):
        dim_datetime = build_dim_datetime(transformed_df)
        dim_zone = build_dim_zone(zones_df)
        dim_payment_type = build_dim_payment_type(transformed_df)
        fact_trips = build_fact_trips(transformed_df)
        agg_hourly_borough = build_agg_hourly_borough_revenue(
            fact_trips, dim_datetime, dim_zone
        )

        tables = {
            "dim_datetime": dim_datetime,
            "dim_zone": dim_zone,
            "dim_payment_type": dim_payment_type,
            "fact_trips": fact_trips,
            "agg_hourly_borough_revenue": agg_hourly_borough,
        }
        for name, df in tables.items():
            log.info("Built table %-28s: %7d rows", name, len(df))
        return tables
