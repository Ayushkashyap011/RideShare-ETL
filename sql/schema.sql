-- RideStream ETL Star Schema DDL (SQLite)
-- Enforce foreign key constraints when loading or querying
PRAGMA foreign_keys = ON;

-- 1. Date/Time Dimension (grain: date + pickup hour)
CREATE TABLE IF NOT EXISTS dim_datetime (
    datetime_key INTEGER PRIMARY KEY,
    pickup_date  TEXT    NOT NULL,
    year         INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    day          INTEGER NOT NULL,
    hour         INTEGER NOT NULL,
    day_of_week  INTEGER NOT NULL,
    day_name     TEXT    NOT NULL,
    is_weekend   INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

-- 2. Taxi Zone Dimension (grain: TLC LocationID)
CREATE TABLE IF NOT EXISTS dim_zone (
    zone_id      INTEGER PRIMARY KEY,
    borough      TEXT    NOT NULL,
    zone_name    TEXT    NOT NULL,
    service_zone TEXT    NOT NULL
);

-- 3. Payment Type Dimension (grain: payment_type_id)
CREATE TABLE IF NOT EXISTS dim_payment_type (
    payment_type_id INTEGER PRIMARY KEY,
    payment_name    TEXT    NOT NULL
);

-- 4. Fact Table (grain: one Yellow Taxi trip)
CREATE TABLE IF NOT EXISTS fact_trips (
    trip_id               INTEGER PRIMARY KEY,
    datetime_key          INTEGER NOT NULL,
    pickup_zone_id        INTEGER NOT NULL,
    dropoff_zone_id       INTEGER NOT NULL,
    payment_type_id       INTEGER NOT NULL,
    pickup_date           TEXT    NOT NULL,
    passenger_count       INTEGER NOT NULL,
    trip_distance         REAL    NOT NULL,
    trip_duration_minutes REAL    NOT NULL,
    avg_speed_mph         REAL    NOT NULL,
    fare_amount           REAL    NOT NULL,
    tip_amount            REAL    NOT NULL,
    total_amount          REAL    NOT NULL,
    FOREIGN KEY (datetime_key)    REFERENCES dim_datetime(datetime_key),
    FOREIGN KEY (pickup_zone_id)  REFERENCES dim_zone(zone_id),
    FOREIGN KEY (dropoff_zone_id) REFERENCES dim_zone(zone_id),
    FOREIGN KEY (payment_type_id) REFERENCES dim_payment_type(payment_type_id)
);

-- 5. Pre-aggregated Summary Table (grain: pickup_date + pickup_hour + borough)
CREATE TABLE IF NOT EXISTS agg_hourly_borough_revenue (
    pickup_date   TEXT    NOT NULL,
    pickup_hour   INTEGER NOT NULL,
    borough       TEXT    NOT NULL,
    trip_count    INTEGER NOT NULL,
    total_revenue REAL    NOT NULL,
    avg_fare      REAL    NOT NULL,
    avg_distance  REAL    NOT NULL,
    PRIMARY KEY (pickup_date, pickup_hour, borough)
);

-- Indexes for analytical and FastAPI read queries
CREATE INDEX IF NOT EXISTS idx_fact_trips_datetime_key   ON fact_trips(datetime_key);
CREATE INDEX IF NOT EXISTS idx_fact_trips_pickup_zone_id ON fact_trips(pickup_zone_id);
CREATE INDEX IF NOT EXISTS idx_fact_trips_payment_type   ON fact_trips(payment_type_id);
CREATE INDEX IF NOT EXISTS idx_fact_trips_pickup_date    ON fact_trips(pickup_date);
