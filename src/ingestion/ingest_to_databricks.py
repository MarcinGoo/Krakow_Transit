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

# Wspólna sesja HTTP (reuse połączeń zamiast handshake przy każdym żądaniu)
session = requests.Session()


def upload_bytes(content: bytes, volume_path: str):
    w.files.upload(volume_path, io.BytesIO(content), overwrite=True)


def _iso(unix_ts) -> str | None:
    """Unix timestamp -> ISO 8601 UTC (None dla 0/braku)."""
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc).isoformat() if unix_ts else None


def sync_static_gtfs():
    static_files = {
        "stops.txt": "static_stops/stops",
        "routes.txt": "static_routes/routes",
        "trips.txt": "static_trips/trips",
        "stop_times.txt": "static_stop_times/stop_times",
    }

    now_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    for prefix, url in [
        ("BUS", URLS["bus_static"]),
        ("TRAM", URLS["tram_static"]),
    ]:
        r = session.get(url, timeout=30)
        r.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(r.content)) as z:
            available = set(z.namelist())
            for txt_name, target_prefix in static_files.items():
                if txt_name in available:
                    target_path = f"{BASE_VOLUME}/{target_prefix}_{prefix}_{now_tag}.csv"
                    upload_bytes(z.read(txt_name), target_path)
    print(
        f"Zsynchronizowano komplet słowników statycznych GTFS z tagiem czasowym {now_tag} (stops, routes, trips, stop_times)."
    )


def fetch_positions(url: str, v_type: str) -> list[dict]:
    r = session.get(url, timeout=15)
    r.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(r.content)

    # Kanoniczny moment snapshotu wg ZTP (nagłówek feedu),
    # a nie lokalny zegar maszyny zbierającej.
    feed_ts = _iso(feed.header.timestamp)
    ingest_ts = datetime.now(timezone.utc).isoformat()

    rows = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        has_trip = v.HasField("trip")
        rows.append({
            "entity_id": entity.id,
            "vehicle_id": v.vehicle.id if v.HasField("vehicle") else None,
            "vehicle_label": v.vehicle.label if v.HasField("vehicle") else None,
            "vehicle_type": v_type,
            "trip_id": v.trip.trip_id if has_trip and v.trip.trip_id else None,
            "route_id": v.trip.route_id if has_trip and v.trip.route_id else None,
            "direction_id": (
                int(v.trip.direction_id)
                if has_trip and v.trip.HasField("direction_id") else None
            ),
            "trip_start_date": (
                v.trip.start_date if has_trip and v.trip.HasField("start_date") else None
            ),
            "trip_schedule_relationship": (
                gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship.Name(
                    v.trip.schedule_relationship
                ) if has_trip else None
            ),
            "latitude": v.position.latitude if v.HasField("position") else None,
            "longitude": v.position.longitude if v.HasField("position") else None,
            "speed_mps": v.position.speed if v.HasField("position") else None,
            "bearing": v.position.bearing if v.HasField("position") else None,
            # Strażnicy HasField: bez nich brakujące pola protobuf dają ""/0,
            # co zafałszowuje dane (0 != NULL).
            "current_stop_sequence": (
                v.current_stop_sequence if v.HasField("current_stop_sequence") else None
            ),
            "stop_id": v.stop_id if v.HasField("stop_id") else None,
            "current_status": (
                gtfs_realtime_pb2.VehiclePosition.VehicleStopStatus.Name(v.current_status)
                if v.HasField("current_status") else None
            ),
            "event_timestamp": _iso(v.timestamp) if v.HasField("timestamp") else None,
            "feed_timestamp": feed_ts,
            "ingest_timestamp": ingest_ts,
        })
    return rows


def fetch_delays(url: str, v_type: str) -> list[dict]:
    r = session.get(url, timeout=15)
    r.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(r.content)

    feed_ts = _iso(feed.header.timestamp)
    ingest_ts = datetime.now(timezone.utc).isoformat()

    delays = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        td = tu.trip  # TripDescriptor

        for stu in tu.stop_time_update:
            # KLUCZOWA POPRAWKA: zachowujemy KAŻDY stop_time_update,
            # również bez pola delay. ZTP dla tramwajów (przypuszczalnie)
            # przesyła bezwzględny czas (time) zamiast delay — poprzednia
            # wersja cichaczem wyrzucała te kursy z danych. Opóźnienie
            # da się potem policzyć w Silver: time - plan z stop_times.
            arrival_delay = (
                stu.arrival.delay
                if stu.HasField("arrival") and stu.arrival.HasField("delay")
                else None
            )
            arrival_time = (
                _iso(stu.arrival.time)
                if stu.HasField("arrival") and stu.arrival.HasField("time")
                else None
            )
            departure_delay = (
                stu.departure.delay
                if stu.HasField("departure") and stu.departure.HasField("delay")
                else None
            )
            departure_time = (
                _iso(stu.departure.time)
                if stu.HasField("departure") and stu.departure.HasField("time")
                else None
            )

            delays.append({
                "trip_id": td.trip_id or None,
                "route_id": td.route_id or None,
                "vehicle_id": tu.vehicle.id if tu.HasField("vehicle") else None,
                "vehicle_type": v_type,
                "stop_id": stu.stop_id if stu.HasField("stop_id") else None,
                "stop_sequence": (
                    stu.stop_sequence if stu.HasField("stop_sequence") else None
                ),
                "arrival_delay": arrival_delay,
                "arrival_time": arrival_time,
                "departure_delay": departure_delay,
                "departure_time": departure_time,
                # schedule_relationship: stop-level NO_DATA to "brak predykcji"
                # (kryją się za nim delay=0 z analizy), SKIPPED = przystanek
                # pominięty; trip-level CANCELED/ADDED odróżnia kursy
                # odwołane/dosyłone od zwykłych.
                "stop_schedule_relationship": (
                    gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.ScheduleRelationship.Name(
                        stu.schedule_relationship
                    ) if stu.HasField("schedule_relationship") else None
                ),
                "trip_schedule_relationship": (
                    gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship.Name(
                        td.schedule_relationship
                    ) if td.HasField("schedule_relationship") else None
                ),
                "direction_id": int(td.direction_id) if td.HasField("direction_id") else None,
                "trip_start_date": td.start_date if td.HasField("start_date") else None,
                "trip_start_time": td.start_time if td.HasField("start_time") else None,
                "feed_timestamp": feed_ts,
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

            tram_delays = sum(1 for r in delays if r["vehicle_type"] == "TRAM")
            print(
                f"[{i+1}/{ITERATIONS}] Wysłano {len(positions)} pozycji oraz"
                f" {len(delays)} opóźnień (w tym tramwajowych: {tram_delays})."
            )
        except Exception as e:
            print(f"[{i+1}/{ITERATIONS}] Błąd: {e}")

        if i < ITERATIONS - 1:
            time.sleep(60)

    # Po zebraniu pełnej godziny danych – automatyczne uruchomienie
    # DLT Pipeline w Databricks!
    if PIPELINE_ID:
        print("Uruchamianie DLT Pipeline w Databricks...")
        w.pipelines.start_update(pipeline_id=PIPELINE_ID)
        print("Pipeline uruchomiony pomyślnie!")
