-- =============================================================
-- GOLD LAYER – krakow_transit.gold (Materialized Views)
-- Agregaty gotowe do podpięcia pod AI/BI Dashboards.
-- Wymagania uwzględnione:
--   * deduplikacja: 1 wiersz na trip_id x stop_id (ostatni snapshot)
--   * strefy czasowe: rozkład GTFS = czas lokalny (Europe/Warsaw),
--     feed RT = UTC; godziny GTFS >= 24 obsłużone przez make_interval
--   * opóźnienie liczone dla TRAM i BUS: arrival_time - plan (UTC)
--   * odrzut „starych deskryptorów”: |delay| > 1h
--   * data sesji + kubełki 15-min (do trendów porannego szczytu)
-- =============================================================
USE CATALOG krakow_transit;
USE SCHEMA gold;

-- -------------------------------------------------------------
-- 0. BAZA: zdeduplikowane zdarzenia przyjazdu z wyliczonym opóźnieniem
--    Wszystkie kolejne MV-ki Gold korzystają z tej tabeli.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_stop_arrivals
COMMENT 'Zdarzenia przyjazdu: 1 wiersz = trip x stop (ostatnia predykcja), delay w sekundach'
AS
WITH dedup AS (
  SELECT * FROM (
    SELECT d.*,
      ROW_NUMBER() OVER (PARTITION BY trip_id, stop_id ORDER BY snapshot_ts DESC) AS rn
    FROM krakow_transit.silver.fact_stop_delays d
    WHERE arrival_time IS NOT NULL
  ) WHERE rn = 1
),
joined AS (
  SELECT
    dd.trip_id,
    dd.vehicle_id,
    dd.vehicle_type,
    dd.stop_id,
    dd.arrival_time,
    dd.snapshot_ts,
    s.scheduled_arrival_time,
    s.stop_sequence,
    t.trip_headsign,
    t.direction_id,
    COALESCE(dd.route_id, t.route_id) AS route_id,
    st.stop_name,
    st.stop_lat,
    st.stop_lon
  FROM dedup dd
  LEFT JOIN krakow_transit.silver.fact_scheduled_stop_times s
    ON s.trip_id = dd.trip_id AND s.stop_id = dd.stop_id
  LEFT JOIN krakow_transit.silver.dim_trip t
    ON t.trip_id = dd.trip_id
  LEFT JOIN krakow_transit.silver.dim_stop st
    ON st.stop_id = dd.stop_id AND st.__END_AT IS NULL
  WHERE s.scheduled_arrival_time LIKE '__:__:__'
),
calc AS (
  SELECT
    j.*,
    CAST(split(j.scheduled_arrival_time, ':')[0] AS INT) AS sched_h,
    CAST(split(j.scheduled_arrival_time, ':')[1] AS INT) AS sched_m,
    CAST(split(j.scheduled_arrival_time, ':')[2] AS INT) AS sched_s,
    from_utc_timestamp(j.arrival_time, 'Europe/Warsaw') AS loc_arr
  FROM joined j
),
final AS (
  SELECT
    c.*,
    to_utc_timestamp(
      CAST(
        CASE WHEN c.sched_h >= 24
             THEN CAST(c.loc_arr AS DATE) - INTERVAL 1 DAY
             ELSE CAST(c.loc_arr AS DATE)
        END AS TIMESTAMP
      ) + make_interval(0, 0, 0, 0, c.sched_h, c.sched_m, c.sched_s),
      'Europe/Warsaw'
    ) AS scheduled_arrival_utc,
    CAST(from_utc_timestamp(c.snapshot_ts, 'Europe/Warsaw') AS DATE) AS session_date
  FROM calc c
)
SELECT
  f.session_date,
  date_trunc('HOUR', from_utc_timestamp(f.snapshot_ts, 'Europe/Warsaw'))
    + make_interval(0, 0, 0, 0, 0, floor(minute(from_utc_timestamp(f.snapshot_ts, 'Europe/Warsaw')) / 15) * 15, 0) AS time_bucket,
  f.trip_id,
  f.vehicle_id,
  f.vehicle_type,
  f.route_id,
  r.route_short_name,
  r.transport_mode,
  f.trip_headsign,
  f.direction_id,
  f.stop_id,
  f.stop_name,
  f.stop_sequence,
  f.stop_lat,
  f.stop_lon,
  f.arrival_time,
  f.scheduled_arrival_utc,
  datediff(SECOND, f.scheduled_arrival_utc, f.arrival_time) AS delay_s
FROM final f
LEFT JOIN krakow_transit.silver.dim_route r
  ON r.route_id = f.route_id AND r.__END_AT IS NULL
WHERE f.arrival_time IS NOT NULL;

-- -------------------------------------------------------------
-- 1. RANKING PUNKTUALNOŚCI LINII
--    OTP w oknie ZTP: -60 s .. +180 s; minimum 10 odczytów na linię.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_route_punctuality
COMMENT 'Punktualność linii per sesja: OTP, P95, odjazdy przed czasem'
AS
SELECT
  session_date,
  transport_mode,
  route_id,
  route_short_name,
  count(*) AS n_arrivals,
  round(100 * avg(CASE WHEN delay_s BETWEEN -60 AND 180 THEN 1.0 ELSE 0.0 END), 1) AS otp_pct,
  round(percentile_approx(delay_s, 0.05), 0) AS delay_p05_s,
  round(percentile_approx(delay_s, 0.5), 0) AS delay_median_s,
  round(percentile_approx(delay_s, 0.95), 0) AS delay_p95_s,
  round(100 * avg(CASE WHEN delay_s < -60 THEN 1.0 ELSE 0.0 END), 1) AS early_departure_pct,
  round(100 * avg(CASE WHEN delay_s > 180 THEN 1.0 ELSE 0.0 END), 1) AS late_pct
FROM gold_stop_arrivals
WHERE abs(delay_s) <= 3600
GROUP BY session_date, transport_mode, route_id, route_short_name
HAVING count(*) >= 10;

-- -------------------------------------------------------------
-- 2. WĄSKIE GARDŁA: przyrost opóźnienia między przystankami
--    delay_delta = opóźnienie na przystanku N+1 minus na N (w kursie).
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_stop_bottlenecks
COMMENT 'Przystanki generujące przyrost opóźnienia (delta między sąsiednimi przystankami kursu)'
AS
WITH seg AS (
  SELECT
    session_date, trip_id, stop_id, stop_name, stop_lat, stop_lon, transport_mode,
    stop_sequence, delay_s,
    delay_s - LAG(delay_s) OVER (
      PARTITION BY session_date, trip_id ORDER BY stop_sequence
    ) AS delay_delta_s
  FROM gold_stop_arrivals
  WHERE abs(delay_s) <= 3600 AND stop_sequence IS NOT NULL
)
SELECT
  session_date,
  stop_id,
  any_value(stop_name) AS stop_name,
  any_value(stop_lat) AS stop_lat,
  any_value(stop_lon) AS stop_lon,
  any_value(transport_mode) AS transport_mode,
  count(*) AS n_segments,
  round(avg(delay_delta_s), 0) AS avg_delta_s,
  round(percentile_approx(delay_delta_s, 0.95), 0) AS p95_delta_s
FROM seg
WHERE delay_delta_s IS NOT NULL
GROUP BY session_date, stop_id
HAVING count(*) >= 5;

-- -------------------------------------------------------------
-- 3. HEATMAPA RUCHU: prędkość z delty GPS (speed_mps z feedu = 0)
--    Siatka ~100 m (3 miejsca po przecinku), kubełki 15-min.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_traffic_heatmap
COMMENT 'Średnia prędkość w komórkach siatki ~100 m (z delty GPS), pod mapę / heatmapę'
AS
WITH moves AS (
  SELECT
    vehicle_id, vehicle_type, event_ts, latitude, longitude,
    LAG(latitude)  OVER (PARTITION BY vehicle_id ORDER BY event_ts) AS prev_lat,
    LAG(longitude) OVER (PARTITION BY vehicle_id ORDER BY event_ts) AS prev_lon,
    LAG(event_ts)   OVER (PARTITION BY vehicle_id ORDER BY event_ts) AS prev_ts
  FROM krakow_transit.silver.fact_vehicle_positions
),
speeds AS (
  SELECT
    m.*,
    3.6 * (
      111320.0 * sqrt(
        power(latitude - prev_lat, 2)
        + power((longitude - prev_lon) * cos(radians(latitude)), 2)
      )
    ) / datediff(SECOND, prev_ts, event_ts) AS speed_kmh
  FROM moves m
  WHERE prev_ts IS NOT NULL
    AND datediff(SECOND, prev_ts, event_ts) > 0
)
SELECT
  CAST(from_utc_timestamp(event_ts, 'Europe/Warsaw') AS DATE) AS session_date,
  date_trunc('HOUR', from_utc_timestamp(event_ts, 'Europe/Warsaw'))
    + make_interval(0, 0, 0, 0, 0, floor(minute(from_utc_timestamp(event_ts, 'Europe/Warsaw')) / 15) * 15, 0) AS time_bucket,
  vehicle_type,
  round(latitude, 3) AS cell_lat,
  round(longitude, 3) AS cell_lon,
  count(*) AS n_readings,
  round(avg(speed_kmh), 1) AS avg_speed_kmh,
  round(percentile_approx(speed_kmh, 0.1), 1) AS p10_speed_kmh,
  round(100 * avg(CASE WHEN speed_kmh < 5 THEN 1.0 ELSE 0.0 END), 1) AS pct_below_5_kmh
FROM speeds
WHERE speed_kmh BETWEEN 0 AND 90
GROUP BY session_date, time_bucket, vehicle_type, round(latitude, 3), round(longitude, 3)
HAVING count(*) >= 3;

-- -------------------------------------------------------------
-- 4. BUNCHING: odstępy między kolejnymi pojazdami tej samej linii
--    na przystanku; odstęp <= 240 s = kandydat na „jazdę stadną”.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_vehicle_bunching
COMMENT 'Odstępy (headway) między kolejnymi kursami linii na przystanku; odstępy <= 4 min flagowane jako bunching'
AS
WITH ordered AS (
  SELECT
    session_date, stop_id, route_id, route_short_name, transport_mode,
    stop_name, stop_lat, stop_lon, trip_id, arrival_time,
    datediff(SECOND,
      LAG(arrival_time) OVER (
        PARTITION BY session_date, stop_id, route_id, direction_id
        ORDER BY arrival_time
      ),
      arrival_time
    ) AS headway_s
  FROM gold_stop_arrivals
  WHERE abs(delay_s) <= 3600
)
SELECT
  session_date,
  stop_id,
  any_value(stop_name) AS stop_name,
  any_value(stop_lat) AS stop_lat,
  any_value(stop_lon) AS stop_lon,
  route_id,
  any_value(route_short_name) AS route_short_name,
  any_value(transport_mode) AS transport_mode,
  count(*) AS n_passages,
  round(min(headway_s), 0) AS min_headway_s,
  round(avg(headway_s), 0) AS avg_headway_s,
  sum(CASE WHEN headway_s <= 240 THEN 1 ELSE 0 END) AS n_bunching
FROM ordered
WHERE headway_s IS NOT NULL
GROUP BY session_date, stop_id, route_id
HAVING count(*) >= 3;

-- -------------------------------------------------------------
-- 5. AKTYWNOŚĆ TABORU
--    Ile pojazdów/kursów w sesji + kto notuje największe opóźnienia.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_fleet_activity
COMMENT 'Aktywność taboru per sesja: liczba kursów, najgorsze i sumaryczne opóźnienia pojazdów'
AS
SELECT
  session_date,
  vehicle_type,
  vehicle_id,
  count(DISTINCT trip_id) AS n_trips,
  count(*) AS n_arrivals,
  round(avg(delay_s), 0) AS avg_delay_s,
  round(percentile_approx(delay_s, 0.95), 0) AS p95_delay_s,
  round(max(delay_s), 0) AS worst_delay_s,
  round(sum(CASE WHEN delay_s > 0 THEN delay_s ELSE 0 END) / 60.0, 1) AS total_late_minutes
FROM gold_stop_arrivals
WHERE abs(delay_s) <= 3600
GROUP BY session_date, vehicle_type, vehicle_id;

-- -------------------------------------------------------------
-- 6. TRENDY SZCZYTU (kubełki 15-min)
--    „Szczyt szczytów”: kiedy w oknie sesji system zaczyna się zatykać.
-- -------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_rush_trends
COMMENT 'Trend w oknie sesji: OTP i opóźnienia w kubełkach 15-minut'
AS
SELECT
  session_date,
  time_bucket,
  vehicle_type,
  count(*) AS n_arrivals,
  round(100 * avg(CASE WHEN delay_s BETWEEN -60 AND 180 THEN 1.0 ELSE 0.0 END), 1) AS otp_pct,
  round(avg(delay_s), 0) AS avg_delay_s,
  round(percentile_approx(delay_s, 0.95), 0) AS p95_delay_s
FROM gold_stop_arrivals
WHERE abs(delay_s) <= 3600
GROUP BY session_date, time_bucket, vehicle_type;
