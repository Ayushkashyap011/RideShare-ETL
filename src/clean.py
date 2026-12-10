"""Clean stage: type casting, null handling, deduplication, and domain validation."""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass

import pandas as pd

from src.config import (
    MAX_PASSENGERS,
    MAX_REASONABLE_DISTANCE,
    MAX_REASONABLE_FARE,
    MIN_PASSENGERS,
    TARGET_MONTH,
    TARGET_YEAR,
    log_stage,
)


@dataclass
class CleaningStats:
    """Row-count audit trail across every cleaning rule."""

    raw_rows: int = 0
    removed_null_timestamps: int = 0
    removed_null_required_fields: int = 0
    removed_duplicates: int = 0
    removed_negative_fares: int = 0
    removed_non_positive_distance: int = 0
    removed_dropoff_before_pickup: int = 0
    removed_invalid_passenger_count: int = 0
    removed_out_of_month_timestamps: int = 0
    removed_unrealistic_outliers: int = 0
    removed_unknown_zones: int = 0
    cleaned_rows: int = 0

    def to_dict(self) -> dict[str, int]:
        """Return stats as a plain dictionary."""
        return asdict(self)


def _apply_filter(
    df: pd.DataFrame,
    keep_mask: pd.Series,
    rule_name: str,
    log: logging.Logger,
) -> tuple[pd.DataFrame, int]:
    """Filter DataFrame by boolean keep_mask and log how many rows were removed."""
    before = len(df)
    filtered = df.loc[keep_mask].copy()
    removed = before - len(filtered)
    log.info("Rule [%-32s] removed %7d rows (%7d remaining)", rule_name, removed, len(filtered))
    return filtered, removed


def clean_zones(zones_df: pd.DataFrame, logger: logging.Logger | None = None) -> pd.DataFrame:
    """Normalize and cast taxi zone lookup table."""
    log = logger or logging.getLogger("ridestream.clean")
    df = zones_df.copy()
    df = df.dropna(subset=["LocationID"]).drop_duplicates(subset=["LocationID"])
    df["LocationID"] = df["LocationID"].astype("int64")
    df["Borough"] = df["Borough"].fillna("Unknown").astype("string").str.strip()
    df["Zone"] = df["Zone"].fillna("Unknown").astype("string").str.strip()
    df["service_zone"] = df["service_zone"].fillna("Unknown").astype("string").str.strip()
    log.info("Cleaned zone lookup: %d unique zones", len(df))
    return df


def clean_trips(
    trips_df: pd.DataFrame,
    valid_zone_ids: set[int] | None = None,
    year: int = TARGET_YEAR,
    month: int = TARGET_MONTH,
    logger: logging.Logger | None = None,
) -> tuple[pd.DataFrame, CleaningStats]:
    """Apply explicit type casts and cleaning rules, logging rows removed per rule."""
    log = logger or logging.getLogger("ridestream.clean")
    stats = CleaningStats(raw_rows=len(trips_df))

    with log_stage(log, "Clean Trips"):
        df = trips_df.copy()
        log.info("Starting cleaning with %d raw rows", len(df))

        # 1. Cast timestamps explicitly from raw strings
        df["tpep_pickup_datetime"] = pd.to_datetime(
            df["tpep_pickup_datetime"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
        )
        df["tpep_dropoff_datetime"] = pd.to_datetime(
            df["tpep_dropoff_datetime"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
        )

        # 2. Drop rows missing pickup or dropoff timestamps
        df, stats.removed_null_timestamps = _apply_filter(
            df,
            df["tpep_pickup_datetime"].notna() & df["tpep_dropoff_datetime"].notna(),
            "Missing pickup/dropoff timestamp",
            log,
        )

        # 3. Drop rows missing critical keys or monetary/distance measures
        required_cols = [
            "PULocationID",
            "DOLocationID",
            "payment_type",
            "fare_amount",
            "tip_amount",
            "total_amount",
            "trip_distance",
        ]
        df, stats.removed_null_required_fields = _apply_filter(
            df,
            df[required_cols].notna().all(axis=1),
            "Missing required key/amount",
            log,
        )

        # 4. Drop duplicate rows
        before_dedup = len(df)
        df = df.drop_duplicates().copy()
        stats.removed_duplicates = before_dedup - len(df)
        log.info(
            "Rule [%-32s] removed %7d rows (%7d remaining)",
            "Duplicate rows",
            stats.removed_duplicates,
            len(df),
        )

        # 5. Remove invalid passenger counts (null or outside 1..6)
        df, stats.removed_invalid_passenger_count = _apply_filter(
            df,
            df["passenger_count"].notna()
            & (df["passenger_count"] >= MIN_PASSENGERS)
            & (df["passenger_count"] <= MAX_PASSENGERS),
            f"Passenger count outside {MIN_PASSENGERS}..{MAX_PASSENGERS}",
            log,
        )

        # Cast integer and float types cleanly now that nulls in required fields are removed
        df["PULocationID"] = df["PULocationID"].astype("int64")
        df["DOLocationID"] = df["DOLocationID"].astype("int64")
        df["payment_type"] = df["payment_type"].astype("int64")
        df["passenger_count"] = df["passenger_count"].astype("int64")
        for float_col in ("trip_distance", "fare_amount", "tip_amount", "total_amount"):
            df[float_col] = df[float_col].astype("float64")

        # 6. Remove negative fares / tips / totals
        df, stats.removed_negative_fares = _apply_filter(
            df,
            (df["fare_amount"] >= 0) & (df["tip_amount"] >= 0) & (df["total_amount"] >= 0),
            "Negative fare/tip/total",
            log,
        )

        # 7. Remove zero or negative trip distance
        df, stats.removed_non_positive_distance = _apply_filter(
            df,
            df["trip_distance"] > 0,
            "Zero or negative distance",
            log,
        )

        # 8. Remove trips where dropoff occurs before pickup
        df, stats.removed_dropoff_before_pickup = _apply_filter(
            df,
            df["tpep_dropoff_datetime"] >= df["tpep_pickup_datetime"],
            "Dropoff before pickup",
            log,
        )

        # 9. Remove trips whose pickup timestamp falls outside the target month
        month_start = pd.Timestamp(year=year, month=month, day=1)
        next_month_start = month_start + pd.DateOffset(months=1)
        df, stats.removed_out_of_month_timestamps = _apply_filter(
            df,
            (df["tpep_pickup_datetime"] >= month_start)
            & (df["tpep_pickup_datetime"] < next_month_start),
            f"Pickup outside {year:04d}-{month:02d}",
            log,
        )

        # 10. Remove extreme sensor/meter errors (keeps quality checks sensible)
        df, stats.removed_unrealistic_outliers = _apply_filter(
            df,
            (df["fare_amount"] <= MAX_REASONABLE_FARE)
            & (df["total_amount"] <= MAX_REASONABLE_FARE * 1.5)
            & (df["trip_distance"] <= MAX_REASONABLE_DISTANCE),
            "Unrealistic fare/distance outlier",
            log,
        )

        # 11. Ensure pickup/dropoff zone IDs exist in zone lookup (FK integrity)
        if valid_zone_ids is not None:
            df, stats.removed_unknown_zones = _apply_filter(
                df,
                df["PULocationID"].isin(valid_zone_ids) & df["DOLocationID"].isin(valid_zone_ids),
                "Unknown pickup/dropoff zone ID",
                log,
            )

        df = df.reset_index(drop=True)
        stats.cleaned_rows = len(df)
        total_removed = stats.raw_rows - stats.cleaned_rows
        pct_kept = (stats.cleaned_rows / stats.raw_rows * 100.0) if stats.raw_rows else 0.0
        log.info(
            "Cleaning complete: %d -> %d rows (%d removed, %.2f%% retained)",
            stats.raw_rows,
            stats.cleaned_rows,
            total_removed,
            pct_kept,
        )
        return df, stats
