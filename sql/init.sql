-- 1. Create the schema
CREATE SCHEMA IF NOT EXISTS aviation_data;

-- 2. Create the flights table
CREATE TABLE IF NOT EXISTS aviation_data.flights (
    icao24            TEXT PRIMARY KEY,
    callsign          TEXT,
    origin_country    TEXT,
    time_position     DOUBLE PRECISION,
    last_contact      DOUBLE PRECISION,
    longitude         DOUBLE PRECISION,
    latitude          DOUBLE PRECISION,
    baro_altitude     DOUBLE PRECISION,
    on_ground         BOOLEAN,
    velocity          DOUBLE PRECISION,
    heading           DOUBLE PRECISION,
    vertical_rate     DOUBLE PRECISION,
    sensors           TEXT,
    geo_altitude      DOUBLE PRECISION,
    squawk            TEXT,
    spi               BOOLEAN,
    position_source   INTEGER,
    ingested_at       TIMESTAMPTZ
);

-- unique key constraint for idempotent
ALTER TABLE aviation_data.flights
ADD CONSTRAINT flights_icao24_unique UNIQUE (icao24);

-- 3. Indexes for common dashboard queries
CREATE INDEX IF NOT EXISTS idx_flights_country
    ON aviation_data.flights (origin_country);

CREATE INDEX IF NOT EXISTS idx_flights_ingested
    ON aviation_data.flights (ingested_at DESC);
