"""Download one month of NYC Yellow Taxi trip data and zone lookup, saving raw CSVs.

Usage:
    python scripts/download_data.py --sample 600000
    python scripts/download_data.py --sample 0   # keep full month
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd
import requests

# Allow running directly as `python scripts/download_data.py` from repo root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import (  # noqa: E402
    RAW_DATA_DIR,
    TAXI_CSV_PATH,
    TLC_PARQUET_URL,
    TLC_ZONE_LOOKUP_URL,
    ZONE_CSV_PATH,
    log_stage,
    setup_logging,
)


def download_file(url: str, dest_path: Path, chunk_size: int = 1024 * 1024) -> None:
    """Stream a file from URL to disk."""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=120) as response:
        response.raise_for_status()
        with open(dest_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=chunk_size):
                if chunk:
                    f.write(chunk)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for sampling."""
    parser = argparse.ArgumentParser(
        description="Download NYC Yellow Taxi data (Parquet -> CSV) and zone lookup."
    )
    parser.add_argument(
        "--sample",
        type=int,
        default=600_000,
        help="Number of rows to sample into raw CSV (0 = keep all rows). Default: 600000.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed used when sampling rows. Default: 42.",
    )
    return parser.parse_args()


def main() -> None:
    """Download TLC Parquet + zone lookup and write raw CSVs to data/raw/."""
    args = parse_args()
    logger = setup_logging()
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

    with log_stage(logger, "Download Zone Lookup"):
        logger.info("Downloading zone lookup from %s", TLC_ZONE_LOOKUP_URL)
        download_file(TLC_ZONE_LOOKUP_URL, ZONE_CSV_PATH)
        zones_df = pd.read_csv(ZONE_CSV_PATH)
        logger.info("Saved %s (%d rows)", ZONE_CSV_PATH, len(zones_df))

    temp_parquet = RAW_DATA_DIR / "_tmp_yellow_tripdata.parquet"
    with log_stage(logger, "Download & Convert Taxi Parquet -> CSV"):
        logger.info("Downloading trip Parquet from %s", TLC_PARQUET_URL)
        download_file(TLC_PARQUET_URL, temp_parquet)

        logger.info("Reading Parquet file %s", temp_parquet)
        df = pd.read_parquet(temp_parquet)
        total_rows = len(df)
        logger.info("Downloaded Parquet contains %d rows and %d columns", total_rows, len(df.columns))

        if args.sample > 0 and args.sample < total_rows:
            df = df.sample(n=args.sample, random_state=args.seed).reset_index(drop=True)
            logger.info("Sampled %d rows (seed=%d)", len(df), args.seed)
        else:
            logger.info("Keeping all %d rows (no downsampling)", total_rows)

        df.to_csv(TAXI_CSV_PATH, index=False)
        logger.info("Saved raw CSV to %s (%d rows)", TAXI_CSV_PATH, len(df))

        # Remove temporary Parquet so data/raw holds only the raw CSV inputs
        temp_parquet.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
