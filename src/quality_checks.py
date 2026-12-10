"""Quality checks stage: verify Parquet-to-SQLite parity, keys, FKs, and value ranges."""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

from src.config import (
    MAX_PASSENGERS,
    MAX_REASONABLE_DISTANCE,
    MAX_REASONABLE_FARE,
    MIN_PASSENGERS,
    PARQUET_DIR,
    WAREHOUSE_DB_PATH,
    log_stage,
)
from src.load import LOAD_ORDER


@dataclass
class CheckResult:
    """Single data quality check result."""

    name: str
    passed: bool
    details: str


def _parquet_row_count(parquet_table_dir: Path) -> int:
    """Count rows in a Parquet file or partitioned Parquet directory."""
    if not parquet_table_dir.exists():
        raise FileNotFoundError(f"Parquet path missing: {parquet_table_dir}")
    dataset = pq.ParquetDataset(str(parquet_table_dir))
    return sum(fragment.metadata.num_rows for fragment in dataset.fragments)


def run_quality_checks(
    db_path: Path = WAREHOUSE_DB_PATH,
    parquet_dir: Path = PARQUET_DIR,
    logger: logging.Logger | None = None,
) -> list[CheckResult]:
    """Run all post-load data quality checks and log a PASS/FAIL summary."""
    log = logger or logging.getLogger("ridestream.quality")
    results: list[CheckResult] = []

    with log_stage(log, "Data Quality Checks"):
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("PRAGMA foreign_keys = ON;")

            # 1. Row count parity: SQLite == Parquet for every table
            for table_name in LOAD_ORDER:
                pq_rows = _parquet_row_count(parquet_dir / table_name)
                sq_rows = conn.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
                passed = (pq_rows == sq_rows) and (sq_rows > 0)
                results.append(
                    CheckResult(
                        name=f"Row count parity ({table_name})",
                        passed=passed,
                        details=f"parquet={pq_rows}, sqlite={sq_rows}",
                    )
                )

            # 2. No nulls in primary/foreign key columns
            null_checks = [
                ("dim_datetime", ["datetime_key"]),
                ("dim_zone", ["zone_id"]),
                ("dim_payment_type", ["payment_type_id"]),
                (
                    "fact_trips",
                    [
                        "trip_id",
                        "datetime_key",
                        "pickup_zone_id",
                        "dropoff_zone_id",
                        "payment_type_id",
                    ],
                ),
                ("agg_hourly_borough_revenue", ["pickup_date", "pickup_hour", "borough"]),
            ]
            for table_name, cols in null_checks:
                where_clause = " OR ".join(f"{col} IS NULL" for col in cols)
                null_count = conn.execute(
                    f"SELECT COUNT(*) FROM {table_name} WHERE {where_clause};"
                ).fetchone()[0]
                results.append(
                    CheckResult(
                        name=f"No null keys ({table_name})",
                        passed=null_count == 0,
                        details=f"null_key_rows={null_count}",
                    )
                )

            # 3. Primary key uniqueness
            pk_checks = [
                ("dim_datetime", "datetime_key"),
                ("dim_zone", "zone_id"),
                ("dim_payment_type", "payment_type_id"),
                ("fact_trips", "trip_id"),
            ]
            for table_name, pk_col in pk_checks:
                total_cnt, distinct_cnt = conn.execute(
                    f"SELECT COUNT(*), COUNT(DISTINCT {pk_col}) FROM {table_name};"
                ).fetchone()
                results.append(
                    CheckResult(
                        name=f"Unique PK ({table_name}.{pk_col})",
                        passed=total_cnt == distinct_cnt,
                        details=f"total={total_cnt}, distinct={distinct_cnt}",
                    )
                )

            agg_total, agg_distinct = conn.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM agg_hourly_borough_revenue),
                    (SELECT COUNT(*) FROM (
                        SELECT DISTINCT pickup_date, pickup_hour, borough
                        FROM agg_hourly_borough_revenue
                    ))
                """
            ).fetchone()
            results.append(
                CheckResult(
                    name="Unique composite PK (agg_hourly_borough_revenue)",
                    passed=agg_total == agg_distinct,
                    details=f"total={agg_total}, distinct={agg_distinct}",
                )
            )

            # 4. Foreign key integrity in fact_trips
            fk_checks = [
                ("datetime_key", "dim_datetime", "datetime_key"),
                ("pickup_zone_id", "dim_zone", "zone_id"),
                ("dropoff_zone_id", "dim_zone", "zone_id"),
                ("payment_type_id", "dim_payment_type", "payment_type_id"),
            ]
            for fk_col, dim_table, dim_pk in fk_checks:
                orphan_cnt = conn.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM fact_trips f
                    LEFT JOIN {dim_table} d ON f.{fk_col} = d.{dim_pk}
                    WHERE d.{dim_pk} IS NULL;
                    """
                ).fetchone()[0]
                results.append(
                    CheckResult(
                        name=f"FK integrity (fact_trips.{fk_col} -> {dim_table})",
                        passed=orphan_cnt == 0,
                        details=f"orphan_rows={orphan_cnt}",
                    )
                )

            fk_pragma_violations = conn.execute("PRAGMA foreign_key_check;").fetchall()
            results.append(
                CheckResult(
                    name="SQLite PRAGMA foreign_key_check",
                    passed=len(fk_pragma_violations) == 0,
                    details=f"violations={len(fk_pragma_violations)}",
                )
            )

            # 5. Sensible value ranges for fare, distance, passengers, duration
            invalid_ranges = conn.execute(
                """
                SELECT COUNT(*)
                FROM fact_trips
                WHERE fare_amount < 0
                   OR fare_amount > ?
                   OR total_amount < 0
                   OR trip_distance <= 0
                   OR trip_distance > ?
                   OR passenger_count < ?
                   OR passenger_count > ?
                   OR trip_duration_minutes < 0;
                """,
                (
                    MAX_REASONABLE_FARE,
                    MAX_REASONABLE_DISTANCE,
                    MIN_PASSENGERS,
                    MAX_PASSENGERS,
                ),
            ).fetchone()[0]
            results.append(
                CheckResult(
                    name="Sensible fare/distance/passenger/duration ranges",
                    passed=invalid_ranges == 0,
                    details=f"out_of_range_rows={invalid_ranges}",
                )
            )
        finally:
            conn.close()

        # Log full PASS/FAIL report
        log.info("-------------------- QUALITY CHECK REPORT --------------------")
        failures = 0
        for res in results:
            status = "PASS" if res.passed else "FAIL"
            if not res.passed:
                failures += 1
            log.info("[%s] %-52s | %s", status, res.name, res.details)
        log.info(
            "Quality Summary: %d/%d checks passed, %d failed",
            len(results) - failures,
            len(results),
            failures,
        )
        log.info("--------------------------------------------------------------")

        if failures > 0:
            raise RuntimeError(f"Data quality checks failed ({failures} failures).")

        return results
