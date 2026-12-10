# RideStream ETL

A clean, portfolio-ready Python batch ETL pipeline that ingests NYC TLC Yellow Taxi trip data (raw CSV), cleans and transforms it with **Pandas**, **PyArrow**, and **SQLite**, models it into a **star schema** warehouse (`warehouse.db`), writes **date-partitioned Parquet** outputs, validates integrity with automated **data quality checks**, and serves analytics via a read-only **FastAPI** service.

> **Pure Python / Zero-Java Stack:** Uses Python 3.11+, Pandas, PyArrow, SQLite (`sqlite3`), FastAPI, Uvicorn, and pytest — no JVM or external cloud services required.

---

## Architecture Diagram

```mermaid
flowchart LR
    A["NYC TLC Parquet + Zone CSV"] -->|scripts/download_data.py| B["data/raw/*.csv (600K sample)"]
    B -->|src/extract.py (explicit schema)| C["Raw DataFrames"]
    C -->|src/clean.py (10 validation rules)| D["Cleaned Trips (551,433 rows)"]
    D -->|src/transform.py (derived metrics + SQL aggs)| E["Transformed DataFrame"]
    E -->|src/model.py| F["Star Schema Tables"]
    F -->|src/load.py (partitioned by pickup_date)| G["data/processed/parquet/"]
    F -->|src/load.py (chunked executemany, FK ON)| H["warehouse.db (SQLite)"]
    G --> I["src/quality_checks.py (21 PASS/FAIL checks)"]
    H --> I
    H -->|read-only sqlite3| J["api/main.py (FastAPI + /docs)"]
```

---

## Star Schema ER Diagram

```mermaid
erDiagram
    dim_datetime ||--o{ fact_trips : "datetime_key"
    dim_zone ||--o{ fact_trips : "pickup_zone_id"
    dim_zone ||--o{ fact_trips : "dropoff_zone_id"
    dim_payment_type ||--o{ fact_trips : "payment_type_id"

    dim_datetime {
        INTEGER datetime_key PK
        TEXT pickup_date
        INTEGER year
        INTEGER month
        INTEGER day
        INTEGER hour
        INTEGER day_of_week
        TEXT day_name
        INTEGER is_weekend
    }

    dim_zone {
        INTEGER zone_id PK
        TEXT borough
        TEXT zone_name
        TEXT service_zone
    }

    dim_payment_type {
        INTEGER payment_type_id PK
        TEXT payment_name
    }

    fact_trips {
        INTEGER trip_id PK
        INTEGER datetime_key FK
        INTEGER pickup_zone_id FK
        INTEGER dropoff_zone_id FK
        INTEGER payment_type_id FK
        TEXT pickup_date
        INTEGER passenger_count
        REAL trip_distance
        REAL trip_duration_minutes
        REAL avg_speed_mph
        REAL fare_amount
        REAL tip_amount
        REAL total_amount
    }

    agg_hourly_borough_revenue {
        TEXT pickup_date PK
        INTEGER pickup_hour PK
        TEXT borough PK
        INTEGER trip_count
        REAL total_revenue
        REAL avg_fare
        REAL avg_distance
    }
```

---

## How to Run

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Download January 2024 NYC Yellow Taxi data & zone lookup (600K sample -> raw CSV)
python scripts/download_data.py

# 3. Run the end-to-end ETL pipeline + data quality checks
python -m src.main

# 4. Start the read-only FastAPI server (interactive docs at http://127.0.0.1:8000/docs)
uvicorn api.main:app --reload

# 5. Run automated tests
pytest -v
```

Optional: pass `--sample 0` to `scripts/download_data.py` to keep the full ~2.96M rows instead of the 600K sample.

---

## Cleaning Rules

Applied in `src/clean.py` on the 600,000-row January 2024 sample (`551,433` retained, `91.91%`):

| # | Cleaning Rule | Condition Removed | Rows Removed |
|---|---------------|-------------------|--------------|
| 1 | Missing pickup/dropoff timestamps | `tpep_pickup_datetime` or `tpep_dropoff_datetime` is null/unparseable | 0 |
| 2 | Missing required key/amount | Null in zone IDs, `payment_type`, `fare_amount`, `tip_amount`, `total_amount`, `trip_distance` | 0 |
| 3 | Duplicate rows | Exact duplicate records across all columns | 0 |
| 4 | Invalid passenger count | `passenger_count` is null or outside `1..6` | 34,715 |
| 5 | Negative fares/tips/totals | `fare_amount < 0`, `tip_amount < 0`, or `total_amount < 0` | 7,177 |
| 6 | Zero or negative distance | `trip_distance <= 0` | 6,669 |
| 7 | Dropoff before pickup | `tpep_dropoff_datetime < tpep_pickup_datetime` | 4 |
| 8 | Out-of-month pickup | `tpep_pickup_datetime` outside `2024-01-01` to `2024-02-01` | 2 |
| 9 | Unrealistic outliers | `fare_amount > 5000`, `total_amount > 7500`, or `trip_distance > 500` | 0 |
| 10 | Unknown zone ID | `PULocationID` or `DOLocationID` missing from `taxi_zone_lookup.csv` | 0 |

---

## Data Quality Checks

Executed automatically after loading by `src/quality_checks.py` (21 checks total):

| Check Category | Target Tables | Validation Logic |
|----------------|---------------|------------------|
| Row count parity | All 5 tables | Parquet row count equals SQLite row count (`> 0`) |
| Non-null keys | All 5 tables | Zero `NULL` values in primary key and foreign key columns |
| Primary key uniqueness | All 5 tables | `COUNT(*) == COUNT(DISTINCT pk)` (composite key checked for aggregate table) |
| Foreign key integrity | `fact_trips` | Zero orphan `datetime_key`, `pickup_zone_id`, `dropoff_zone_id`, `payment_type_id` + `PRAGMA foreign_key_check` |
| Sensible value ranges | `fact_trips` | `0 <= fare_amount <= 5000`, `total_amount >= 0`, `0 < trip_distance <= 500`, `1 <= passenger_count <= 6`, `trip_duration_minutes >= 0` |

---

## Example SQL Queries & Sample Output

### 1. Trips & Revenue by Pickup Borough
```sql
SELECT z.borough, COUNT(*) AS trips,
       ROUND(SUM(f.total_amount), 2) AS total_revenue,
       ROUND(AVG(f.fare_amount), 2) AS avg_fare
FROM fact_trips f
JOIN dim_zone z ON f.pickup_zone_id = z.zone_id
GROUP BY z.borough
ORDER BY total_revenue DESC;
```
Sample output:
| borough | trips | total_revenue | avg_fare |
|---------|-------|---------------|----------|
| Manhattan | 494,620 | 11,205,397.60 | 14.74 |
| Queens | 50,494 | 3,679,835.21 | 53.18 |
| Brooklyn | 3,366 | 110,520.27 | 28.56 |
| Unknown | 1,955 | 62,305.31 | 23.03 |
| Bronx | 983 | 34,869.63 | 32.61 |

### 2. Tip Behavior by Payment Type
```sql
SELECT p.payment_name, COUNT(*) AS trips,
       ROUND(SUM(f.tip_amount), 2) AS total_tips,
       ROUND(AVG(f.tip_amount), 2) AS avg_tip
FROM fact_trips f
JOIN dim_payment_type p ON f.payment_type_id = p.payment_type_id
GROUP BY p.payment_name
ORDER BY trips DESC;
```
Sample output:
| payment_name | trips | total_tips | avg_tip |
|--------------|-------|------------|---------|
| Credit card | 460,383 | 1,912,333.00 | 4.15 |
| Cash | 84,423 | 10.18 | 0.00 |
| Dispute | 4,614 | 5.76 | 0.00 |
| No charge | 2,013 | 22.27 | 0.01 |

### 3. Weekday vs. Weekend Speed & Duration
```sql
SELECT CASE WHEN d.is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       COUNT(*) AS trips,
       ROUND(AVG(f.trip_distance), 2) AS avg_miles,
       ROUND(AVG(f.trip_duration_minutes), 2) AS avg_minutes,
       ROUND(AVG(f.avg_speed_mph), 2) AS avg_mph
FROM fact_trips f
JOIN dim_datetime d ON f.datetime_key = d.datetime_key
GROUP BY d.is_weekend;
```
Sample output:
| day_type | trips | avg_miles | avg_minutes | avg_mph |
|----------|-------|-----------|-------------|---------|
| Weekday | 411,230 | 3.30 | 16.01 | 11.72 |
| Weekend | 140,203 | 3.23 | 14.56 | 13.19 |

### 4. Top 5 Peak Revenue Hours
```sql
SELECT d.hour AS pickup_hour, COUNT(*) AS trips,
       ROUND(SUM(f.total_amount), 2) AS total_revenue
FROM fact_trips f
JOIN dim_datetime d ON f.datetime_key = d.datetime_key
GROUP BY d.hour
ORDER BY total_revenue DESC
LIMIT 5;
```
Sample output:
| pickup_hour | trips | total_revenue |
|-------------|-------|---------------|
| 17 | 38,401 | 1,074,938.33 |
| 16 | 35,958 | 1,074,910.48 |
| 18 | 39,568 | 1,059,991.21 |
| 15 | 35,917 | 984,881.59 |
| 19 | 34,607 | 964,908.99 |

---

## FastAPI Endpoints

- `GET /health` — Database health and `fact_trips` row count
- `GET /trips/summary` — Total trips, total revenue, average fare, average distance
- `GET /revenue/by-hour` — Trip counts and revenue per pickup hour (0–23)
- `GET /revenue/by-borough` — Trip counts and revenue per pickup borough
- `GET /zones/top?limit=10` — Top pickup zones ordered by revenue
- `GET /docs` — Interactive Swagger/OpenAPI documentation

---

## What I Would Improve Next

1. **Orchestration with Apache Airflow / Prefect:** Schedule monthly DAGs with retries, alerting, and task-level SLAs instead of a single CLI script.
2. **Incremental / Watermark Loads:** Partition loads by `year_month` or `pickup_date` so new months append or upsert without rebuilding the entire warehouse.
3. **Production Warehouse (PostgreSQL / DuckDB):** Replace SQLite with PostgreSQL for concurrent analytical writes/reads, or DuckDB/Polars for faster columnar analytical queries without JVM overhead.
4. **Cloud Object Storage (S3 / GCS):** Store raw CSVs and partitioned Parquet lakehouse layers in object storage rather than local disk.
