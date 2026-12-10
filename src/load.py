"""Load stage: write partitioned Parquet datasets and idempotently load SQLite."""

from __future__ import annotations

import logging
import shutil
import sqlite3
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import (
    PARQUET_DIR,
    SCHEMA_SQL_PATH,
    SQLITE_CHUNK_SIZE,
    WAREHOUSE_DB_PATH,
    log_stage,
)

# Load order respects foreign key dependencies (dimensions before fact)
LOAD_ORDER = [
    "dim_datetime",
    "dim_zone",
    "dim_payment_type",
    "fact_trips",
    "agg_hourly_borough_revenue",
]


def write_parquet_tables(
    tables: dict[str, pd.DataFrame],
    parquet_dir: Path = PARQUET_DIR,
    logger: logging.Logger | None = None,
) -> None:
    """Write all star-schema tables to Parquet, partitioning fact_trips by pickup_date."""
    log = logger or logging.getLogger("ridestream.load")
    with log_stage(log, "Write Parquet"):
        parquet_dir.mkdir(parents=True, exist_ok=True)

        for table_name in LOAD_ORDER:
            df = tables[table_name]
            target_dir = parquet_dir / table_name

            # Clear previous run output so Parquet writes are idempotent
            if target_dir.exists():
                shutil.rmtree(target_dir)
            target_dir.mkdir(parents=True, exist_ok=True)

            arrow_table = pa.Table.from_pandas(df, preserve_index=False)
            if table_name == "fact_trips":
                pq.write_to_dataset(
                    arrow_table,
                    root_path=str(target_dir),
                    partition_cols=["pickup_date"],
                )
                log.info(
                    "Wrote partitioned Parquet for %-26s (%d rows) -> %s",
                    table_name,
                    len(df),
                    target_dir,
                )
            else:
                out_file = target_dir / f"{table_name}.parquet"
                pq.write_table(arrow_table, out_file)
                log.info(
                    "Wrote Parquet for %-26s (%d rows) -> %s",
                    table_name,
                    len(df),
                    out_file,
                )


def _insert_dataframe_in_chunks(
    conn: sqlite3.Connection,
    table_name: str,
    df: pd.DataFrame,
    chunk_size: int,
) -> None:
    """Insert a DataFrame into SQLite in chunks using parameterized executemany."""
    if df.empty:
        return

    cols = list(df.columns)
    placeholders = ", ".join(["?"] * len(cols))
    col_list = ", ".join(cols)
    sql = f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})"

    # Convert pandas/numpy scalars to native Python types for sqlite3 compatibility
    total_rows = len(df)
    for start in range(0, total_rows, chunk_size):
        chunk = df.iloc[start : start + chunk_size]
        records = list(chunk.itertuples(index=False, name=None))
        conn.executemany(sql, records)


def load_sqlite_warehouse(
    tables: dict[str, pd.DataFrame],
    db_path: Path = WAREHOUSE_DB_PATH,
    schema_path: Path = SCHEMA_SQL_PATH,
    chunk_size: int = SQLITE_CHUNK_SIZE,
    logger: logging.Logger | None = None,
) -> None:
    """Create SQLite schema with FKs enabled and idempotently load all tables in chunks."""
    log = logger or logging.getLogger("ridestream.load")
    if not schema_path.exists():
        raise FileNotFoundError(f"Schema SQL not found at {schema_path}")

    schema_sql = schema_path.read_text(encoding="utf-8")

    with log_stage(log, "Load SQLite Warehouse"):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(db_path)
        try:
            # Drop tables in reverse FK dependency order for idempotent re-runs
            with conn:
                conn.execute("PRAGMA foreign_keys = ON;")
                for table_name in reversed(LOAD_ORDER):
                    conn.execute(f"DROP TABLE IF EXISTS {table_name};")

            # executescript commits any open transaction and executes DDL
            conn.executescript(schema_sql)

            # Re-enable foreign keys after executescript and bulk load in chunks
            conn.execute("PRAGMA foreign_keys = ON;")
            with conn:
                for table_name in LOAD_ORDER:
                    df = tables[table_name]
                    _insert_dataframe_in_chunks(conn, table_name, df, chunk_size=chunk_size)
                    log.info(
                        "Loaded %-28s into SQLite (%7d rows, chunk_size=%d)",
                        table_name,
                        len(df),
                        chunk_size,
                    )
        finally:
            conn.close()
        log.info("SQLite warehouse ready at %s", db_path)
