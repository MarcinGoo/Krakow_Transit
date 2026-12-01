-- =============================================================
-- SILVER LAYER – krakow_transit.silver (AUTO CDC)
-- Wymiary zasilane przez AUTO CDC (SCD Type 2 oraz SCD Type 1)
-- + tabele faktów append-only ze strumienia realtime.
-- =============================================================
USE CATALOG krakow_transit;
USE SCHEMA silver;

-- -------------------------------------------------------------
-- 1. WYMIAR: PRZYSTANKI (dim_stop) – SCD TYPE 2
--    Śledzi historię zmian nazw, kodów oraz współrzędnych GPS
--    przystanków (automatyczne kolumny __START_AT i __END_AT).
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE dim_stop (
  stop_id STRING,
  stop_code STRING,
  stop_name STRING,
  stop_lat DOUBLE,
  stop_lon DOUBLE,
  zone_id STRING,
  _bronze_ingested_at TIMESTAMP,
  __START_AT TIMESTAMP,
  __END_AT TIMESTAMP
)
COMMENT 'Słownik przystanków z historią zmian (SCD Type 2)';

CREATE FLOW dim_stop_cdc_flow AS
AUTO CDC INTO dim_stop
FROM (
  SELECT
    stop_id,
    stop_code,
    stop_name,
    stop_lat,
    stop_lon,
    CAST(zone_id AS STRING) AS zone_id,
    _bronze_ingested_at
  FROM STREAM(bronze.bronze_gtfs_stops)
  WHERE stop_id IS NOT NULL
)
KEYS (stop_id)
SEQUENCE BY _bronze_ingested_at
COLUMNS * EXCEPT (_bronze_ingested_at)
STORED AS SCD TYPE 2;

-- -------------------------------------------------------------
-- 2. WYMIAR: LINIE (dim_route) – SCD TYPE 2
--    Transformacje (CAST oraz mapowanie transport_mode) robimy
--    w strumieniowym podzapytaniu przed wejściem do AUTO CDC.
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE dim_route (
  route_id STRING,
  agency_id STRING,
  route_short_name STRING,
  route_long_name STRING,
  route_type INT,
  transport_mode STRING,
  _bronze_ingested_at TIMESTAMP,
  __START_AT TIMESTAMP,
  __END_AT TIMESTAMP
)
COMMENT 'Słownik linii autobusowych i tramwajowych z historią zmian (SCD Type 2)';

CREATE FLOW dim_route_cdc_flow AS
AUTO CDC INTO dim_route
FROM (
  SELECT
    route_id,
    agency_id,
    CAST(route_short_name AS STRING) AS route_short_name,
    CAST(route_long_name AS STRING) AS route_long_name,
    route_type,
    CASE route_type
      WHEN 3   THEN 'BUS'
      WHEN 900 THEN 'TRAM'
      ELSE 'OTHER'
    END AS transport_mode,
    _bronze_ingested_at
  FROM STREAM(bronze.bronze_gtfs_routes)
  WHERE route_id IS NOT NULL
)
KEYS (route_id)
SEQUENCE BY _bronze_ingested_at
COLUMNS * EXCEPT (_bronze_ingested_at)
STORED AS SCD TYPE 2;

-- -------------------------------------------------------------
-- 3. WYMIAR: POJAZDY (dim_vehicle) – SCD TYPE 1
--    Deduplikacja strumieniowa do najnowszego stanu pojazdu.
--    W kolejności zdarzeń (SEQUENCE BY) używamy czasu z GPS,
--    a awaryjnie czasu zaczytania do Bronze.
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE dim_vehicle (
  vehicle_id STRING,
  vehicle_type STRING,
  seq_ts TIMESTAMP
)
COMMENT 'Aktualny słownik pojazdów w ruchu (SCD Type 1)';

CREATE FLOW dim_vehicle_cdc_flow AS
AUTO CDC INTO dim_vehicle
FROM (
  SELECT
    vehicle_id,
    vehicle_type,
    COALESCE(try_cast(event_timestamp AS TIMESTAMP), _bronze_ingested_at) AS seq_ts
  FROM STREAM(bronze.bronze_vehicle_positions)
  WHERE vehicle_id IS NOT NULL
)
KEYS (vehicle_id)
SEQUENCE BY seq_ts
COLUMNS * EXCEPT (seq_ts)
STORED AS SCD TYPE 1;

-- -------------------------------------------------------------
-- 4. FAKT: OPÓŹNIENIA NA PRZYSTANKACH (fact_stop_delays)
--    Append-only: każdy snapshot API dokłada nowe odczyty.
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE fact_stop_delays (
  CONSTRAINT expect_delay_positive EXPECT (delay_seconds > -3600),
  CONSTRAINT expect_snapshot_ts EXPECT (snapshot_ts IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Odczyty opóźnień: 1 wiersz = trip x stop w jednym snapshocie'
AS
SELECT
  trip_id,
  route_id,
  vehicle_id,
  stop_id,
  stop_sequence,
  delay_seconds,
  try_cast(ingest_timestamp AS TIMESTAMP) AS snapshot_ts
FROM STREAM bronze.bronze_trip_delays;

-- -------------------------------------------------------------
-- 5. FAKT: POZYCJE GPS POJAZDÓW (fact_vehicle_positions)
--    Append-only ze snapshotów GPS.
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE fact_vehicle_positions (
  CONSTRAINT expect_event_ts EXPECT (event_ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT expect_in_krakow EXPECT (latitude BETWEEN 49.9 AND 50.3 AND longitude BETWEEN 19.6 AND 20.4)
)
COMMENT 'Odczyty GPS: 1 wiersz = pozycja pojazdu w chwili event_ts'
AS
SELECT
  vehicle_id,
  vehicle_type,
  trip_id,
  route_id,
  stop_id,
  current_stop_sequence,
  current_status,
  try_cast(event_timestamp AS TIMESTAMP) AS event_ts,
  latitude,
  longitude,
  bearing,
  speed_mps
FROM STREAM bronze.bronze_vehicle_positions;


-- -------------------------------------------------------------
-- 6. WYMIAR: KURSY I KIERUNKI (dim_trip) – AUTO CDC (SCD TYPE 1)
--    Mapuje trip_id na kierunek jazdy (trip_headsign) oraz linię.
-- -------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE dim_trip (
  trip_id STRING,
  route_id STRING,
  service_id STRING,
  trip_headsign STRING,
  direction_id INT,
  _bronze_ingested_at TIMESTAMP
)
COMMENT 'Słownik kursów z kierunkami jazdy (SCD Type 1)';

CREATE FLOW dim_trip_cdc_flow AS
AUTO CDC INTO dim_trip
FROM (
  SELECT
    CAST(trip_id AS STRING) AS trip_id,
    CAST(route_id AS STRING) AS route_id,
    CAST(service_id AS STRING) AS service_id,
    trip_headsign,
    TRY_CAST(direction_id AS INT) AS direction_id,
    _bronze_ingested_at
  FROM STREAM(bronze.bronze_gtfs_trips)
  WHERE trip_id IS NOT NULL
)
KEYS (trip_id)
SEQUENCE BY _bronze_ingested_at
COLUMNS * EXCEPT (_bronze_ingested_at)
STORED AS SCD TYPE 1;

-- -------------------------------------------------------------
-- 7. TABELA ROZKŁADOWA: PLANOWANE ODJAZDY (fact_scheduled_stop_times)
--    Materialized View z deduplikacją do najnowszego zrzutu rozkładu.
--    Umożliwia porównanie planu z rzeczywistością (Ghost Buses).
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW fact_scheduled_stop_times
COMMENT 'Aktualny rozkład jazdy: planowane czasy przyjazdu i odjazdu na przystankach'
AS
WITH ranked AS (
  SELECT
    CAST(trip_id AS STRING) AS trip_id,
    CAST(stop_id AS STRING) AS stop_id,
    TRY_CAST(stop_sequence AS INT) AS stop_sequence,
    arrival_time AS scheduled_arrival_time,
    departure_time AS scheduled_departure_time,
    ROW_NUMBER() OVER (
      PARTITION BY trip_id, stop_sequence
      ORDER BY _bronze_ingested_at DESC, _source_file DESC
    ) AS rn
  FROM bronze.bronze_gtfs_stop_times
  WHERE trip_id IS NOT NULL AND stop_id IS NOT NULL
)
SELECT
  trip_id,
  stop_id,
  stop_sequence,
  scheduled_arrival_time,
  scheduled_departure_time
FROM ranked
WHERE rn = 1;
