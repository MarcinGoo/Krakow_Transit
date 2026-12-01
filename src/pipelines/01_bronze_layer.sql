-- ---------------------------------------------------------
-- 1. POZYCJE GPS POJAZDÓW (Strumień faktów - JSON)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_vehicle_positions
COMMENT 'Surowe odczyty GPS autobusów i tramwajów w Krakowie (GTFS-RT)'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/positions',
  format => 'json',
  inferColumnTypes => true
);

-- ---------------------------------------------------------
-- 2. OPÓŹNIENIA NA PRZYSTANKACH (Strumień faktów - JSON)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_trip_delays
COMMENT 'Surowe predykcje i odczyty opóźnień na przystankach (GTFS-RT)'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/delays',
  format => 'json',
  inferColumnTypes => true
);

-- ---------------------------------------------------------
-- 3. SŁOWNIK PRZYSTANKÓW (Wsad pod CDC dla wymiaru - CSV)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_gtfs_stops
COMMENT 'Surowe zrzuty przystanków z paczek statycznych GTFS (CSV)'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/static_stops',
  format => 'csv',
  header => true,
  inferColumnTypes => true
);

-- ---------------------------------------------------------
-- 4. SŁOWNIK LINII KOMUNIKACYJNYCH (Wsad pod CDC dla wymiaru - CSV)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_gtfs_routes
COMMENT 'Surowe zrzuty linii autobusowych i tramwajowych z GTFS (CSV)'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/static_routes',
  format => 'csv',
  header => true,
  inferColumnTypes => true
);

-- ---------------------------------------------------------
-- 5. SŁOWNIK KURSÓW I KIERUNKÓW JAZDY (CSV)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_gtfs_trips
COMMENT 'Surowe definicje kursów (trip_id -> route_id, kierunek headsign) z GTFS'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/static_trips',
  format => 'csv',
  header => true,
  inferColumnTypes => true
);

-- ---------------------------------------------------------
-- 6. ROZKŁAD JAZDY NA PRZYSTANKACH (CSV)
-- ---------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_gtfs_stop_times
COMMENT 'Surowy rozkład jazdy (planowane godziny przyjazdu i odjazdu) z GTFS'
AS
SELECT
  *,
  current_timestamp() AS _bronze_ingested_at,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/krakow_transit/landing/raw_gtfs/static_stop_times',
  format => 'csv',
  header => true,
  inferColumnTypes => true
);
