from datetime import datetime, timezone
import io
import json
import os
import time
import zipfile
from databricks.sdk import WorkspaceClient
from google.transit import gtfs_realtime_pb2
import requests

w = WorkspaceClient()

BASE_VOLUME = "/Volumes/krakow_transit/landing/raw_gtfs"
PIPELINE_ID = os.getenv("PIPELINE_ID")

URLS = {
    "bus_positions": "https://gtfs.ztp.krakow.pl/VehiclePositions_A.pb",
    "tram_positions": "https://gtfs.ztp.krakow.pl/VehiclePositions_T.pb",
    "bus_updates": "https://gtfs.ztp.krakow.pl/TripUpdates_A.pb",
    "tram_updates": "https://gtfs.ztp.krakow.pl/TripUpdates_T.pb",
    "bus_static": "https://gtfs.ztp.krakow.pl/GTFS_KRK_A.zip",
    "tram_static": "https://gtfs.ztp.krakow.pl/GTFS_KRK_T.zip",
}


def upload_bytes(content: bytes, volume_path: str):
  w.files.upload(volume_path, io.BytesIO(content), overwrite=True)


def sync_static_gtfs():
  static_files = {
      "stops.txt": "static_stops/stops",
      "routes.txt": "static_routes/routes",
      "trips.txt": "static_trips/trips",
      "stop_times.txt": "static_stop_times/stop_times",
  }

  for prefix, url in [
      ("BUS", URLS["bus_static"]),
      ("TRAM", URLS["tram_static"]),
  ]:
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
      available = set(z.namelist())
      for txt_name, target_prefix in static_files.items():
        if txt_name in available:
          upload_bytes(
              z.read(txt_name), f"{BASE_VOLUME}/{target_prefix}_{prefix}.csv"
          )
  print(
      "Zsynchronizowano komplet słowników statycznych GTFS (stops, routes,"
      " trips, stop_times)."
  )

def fetch_positions(url: str, v_type: str) -> list[dict]:
  r = requests.get(url, timeout=15)
  r.raise_for_status()
  feed = gtfs_realtime_pb2.FeedMessage()
  feed.ParseFromString(r.content)
  ingest_ts = datetime.now(timezone.utc).isoformat()
  rows = []
  for entity in feed.entity:
    if entity.HasField("vehicle"):
      v = entity.vehicle
      rows.append({
          "entity_id": entity.id,
          "vehicle_type": v_type,
          "vehicle_id": v.vehicle.id if v.HasField("vehicle") else None,
          "vehicle_label": v.vehicle.label if v.HasField("vehicle") else None,
          "trip_id": v.trip.trip_id if v.HasField("trip") else None,
          "route_id": v.trip.route_id if v.HasField("trip") else None,
          "latitude": v.position.latitude if v.HasField("position") else None,
          "longitude": v.position.longitude if v.HasField("position") else None,
          "speed_mps": v.position.speed if v.HasField("position") else None,
          "bearing": v.position.bearing if v.HasField("position") else None,
          "current_stop_sequence": v.current_stop_sequence,
          "stop_id": v.stop_id,
          "current_status": gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(
              v.current_status
          ),
          "event_timestamp": (
              datetime.fromtimestamp(v.timestamp, tz=timezone.utc).isoformat()
              if v.timestamp
              else None
          ),
          "ingest_timestamp": ingest_ts,
      })
  return rows


def fetch_delays(url: str, v_type: str) -> list[dict]:
  r = requests.get(url, timeout=15)
  r.raise_for_status()
  feed = gtfs_realtime_pb2.FeedMessage()
  feed.ParseFromString(r.content)
  ingest_ts = datetime.now(timezone.utc).isoformat()
  delays = []
  for entity in feed.entity:
    if entity.HasField("trip_update"):
      tu = entity.trip_update
      for stu in tu.stop_time_update:
        delay_sec = None
        if stu.HasField("arrival") and stu.arrival.HasField("delay"):
          delay_sec = stu.arrival.delay
        elif stu.HasField("departure") and stu.departure.HasField("delay"):
          delay_sec = stu.departure.delay
        if delay_sec is not None:
          delays.append({
              "trip_id": tu.trip.trip_id,
              "route_id": tu.trip.route_id,
              "vehicle_id": tu.vehicle.id if tu.HasField("vehicle") else None,
              "vehicle_type": v_type,
              "stop_id": stu.stop_id,
              "stop_sequence": stu.stop_sequence,
              "delay_seconds": delay_sec,
              "ingest_timestamp": ingest_ts,
          })
  return delays


if __name__ == "__main__":
  sync_static_gtfs()

  ITERATIONS = int(os.getenv("ITERATIONS", "60"))
  for i in range(ITERATIONS):
    try:
      ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
      positions = fetch_positions(
          URLS["bus_positions"], "BUS"
      ) + fetch_positions(URLS["tram_positions"], "TRAM")
      delays = fetch_delays(URLS["bus_updates"], "BUS") + fetch_delays(
          URLS["tram_updates"], "TRAM"
      )

      pos_bytes = "\n".join(
          json.dumps(r, ensure_ascii=False) for r in positions
      ).encode("utf-8")
      del_bytes = "\n".join(
          json.dumps(r, ensure_ascii=False) for r in delays
      ).encode("utf-8")

      upload_bytes(pos_bytes, f"{BASE_VOLUME}/positions/positions_{ts}.json")
      upload_bytes(del_bytes, f"{BASE_VOLUME}/delays/delays_{ts}.json")

      print(
          f"[{i+1}/{ITERATIONS}] Wysłano {len(positions)} pozycji oraz"
          f" {len(delays)} opóźnień."
      )
    except Exception as e:
      print(f"[{i+1}/{ITERATIONS}] Błąd: {e}")

    if i < ITERATIONS - 1:
      time.sleep(60)

  # Po zebraniu pełnej godziny danych – automatyczne uruchomienie DLT Pipeline w Databricks!
  if PIPELINE_ID:
    print("Uruchamianie DLT Pipeline w Databricks...")
    w.pipelines.start_update(pipeline_id=PIPELINE_ID)
    print("Pipeline uruchomiony pomyślnie!")
