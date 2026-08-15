import os
import sys
from kafka import KafkaProducer
from faker import Faker
from collections import deque
import json
import random
import time
from datetime import datetime, timedelta
import pytz

sys.path.insert(0, os.path.dirname(__file__))
from reference_data import (  # noqa: E402
    ROAD_IDS, ROAD_BY_ID, ZONE_IDS, ZONE_BY_ID,
    VEHICLE_TYPES, VEHICLE_TYPE_WEIGHTS,
    WEATHER, WEATHER_WEIGHTS,
    INCIDENT_TYPES,
)

fake = Faker()

IST = pytz.timezone("Asia/Kolkata")

vehicle_cache = deque(maxlen=500)  # bounded so a long-running producer doesn't leak memory

# Weighted so common real-world failure modes (sensor dropout, GPS noise) show
# up far more often than rare ones (a fully corrupted payload), instead of
# every corruption type being equally likely.
DIRTY_TYPE_WEIGHTS = {
    "null_speed": 0.22,
    "negative_speed": 0.08,
    "extreme_speed": 0.08,
    "duplicate_vehicle": 0.15,
    "late_event": 0.15,
    "future_event": 0.10,
    "wrong_datatype": 0.10,
    "schema_drift": 0.07,
    "corrupt_json": 0.05,
}


def _weighted_choice(options, weights):
    return random.choices(options, weights=weights, k=1)[0]


def _diurnal_congestion_level(hour: int) -> int:
    """
    Returns a congestion level (1-5) shaped around a realistic AM/PM
    commute double-hump instead of a flat uniform random draw, so charts
    that trend by hour (peak-hour bars, the rolling congestion line) show
    an actual pattern rather than noise.
    """
    if hour in (8, 9, 10) or hour in (17, 18, 19, 20):
        return random.choices([3, 4, 5], weights=[0.25, 0.40, 0.35])[0]
    if hour in (0, 1, 2, 3, 4, 5):
        return random.choices([1, 2], weights=[0.7, 0.3])[0]
    return random.choices([1, 2, 3], weights=[0.3, 0.45, 0.25])[0]


def _direction_for_hour(hour: int) -> str:
    """Inbound-heavy in the AM commute, outbound-heavy in the PM commute."""
    if hour in (7, 8, 9, 10):
        return _weighted_choice(["INBOUND", "OUTBOUND"], [0.7, 0.3])
    if hour in (17, 18, 19, 20):
        return _weighted_choice(["INBOUND", "OUTBOUND"], [0.3, 0.7])
    return random.choice(["INBOUND", "OUTBOUND"])


def _incident_for_weather(weather: str) -> str:
    """Waterlogging is realistically far more likely in rain/storms than clear weather."""
    if weather in ("RAIN", "STORM"):
        return _weighted_choice(INCIDENT_TYPES, [0.80, 0.03, 0.03, 0.14])
    return _weighted_choice(INCIDENT_TYPES, [0.95, 0.02, 0.025, 0.005])


def generate_clean_event(event_dt: datetime = None):
    """
    Generates one realistic traffic event.

    event_dt: the timestamp to model this event around (defaults to now).
    Passing a historical datetime lets generate_backfill_events() spread
    events across a full day so diurnal patterns are visible immediately,
    instead of only emerging after running the live producer for 24h.
    """
    if event_dt is None:
        event_dt = datetime.now(pytz.utc)

    hour_ist = event_dt.astimezone(IST).hour

    vid = fake.uuid4()
    vehicle_cache.append(vid)

    road_id = random.choice(ROAD_IDS)
    road = ROAD_BY_ID[road_id]
    zone_id = random.choice(ZONE_IDS)
    zone = ZONE_BY_ID[zone_id]
    weather = _weighted_choice(WEATHER, WEATHER_WEIGHTS)
    incident = _incident_for_weather(weather)

    congestion = _diurnal_congestion_level(hour_ist)
    if incident != "NONE":
        congestion = min(5, congestion + random.choice([1, 2]))

    # Speed derived from the road's real speed limit, pulled down by
    # congestion, plus a little sensor noise — not an independent random draw.
    congestion_drag = (congestion - 1) / 5.0  # 0.0 (free flow) .. 0.8 (gridlock)
    base_speed = road["speed_limit"] * (1 - 0.65 * congestion_drag)
    speed = max(2, int(random.gauss(base_speed, 6)))

    # Small jitter around the zone centroid so points don't all stack exactly
    lat = round(zone["lat"] + random.uniform(-0.01, 0.01), 6)
    lon = round(zone["lon"] + random.uniform(-0.01, 0.01), 6)

    return {
        "vehicle_id": vid,
        "vehicle_type": _weighted_choice(VEHICLE_TYPES, VEHICLE_TYPE_WEIGHTS),
        "road_id": road_id,
        "city_zone": zone_id,
        "direction": _direction_for_hour(hour_ist),
        "speed": speed,
        "congestion_level": congestion,
        "weather": weather,
        "incident_flag": incident,
        "lat": lat,
        "lon": lon,
        "event_time": event_dt.isoformat()
    }


def generate_dirty_event(event_dt: datetime = None):

    dirty_type = _weighted_choice(list(DIRTY_TYPE_WEIGHTS.keys()), list(DIRTY_TYPE_WEIGHTS.values()))

    base = generate_clean_event(event_dt)

    if dirty_type == "null_speed":
        base["speed"] = None

    elif dirty_type == "negative_speed":
        base["speed"] = -40

    elif dirty_type == "extreme_speed":
        base["speed"] = 420

    elif dirty_type == "duplicate_vehicle" and vehicle_cache:
        base["vehicle_id"] = random.choice(vehicle_cache)

    elif dirty_type == "late_event":
        ref = event_dt or datetime.now(pytz.utc)
        base["event_time"] = (
            ref - timedelta(minutes=random.randint(10, 120))
        ).isoformat()

    elif dirty_type == "future_event":
        ref = event_dt or datetime.now(pytz.utc)
        base["event_time"] = (
            ref + timedelta(minutes=random.randint(5, 60))
        ).isoformat()

    elif dirty_type == "wrong_datatype":
        base["speed"] = "FAST"

    elif dirty_type == "schema_drift":
        base["road_condition"] = random.choice(["GOOD", "BAD", "UNDER_CONSTRUCTION"])

    elif dirty_type == "corrupt_json":
        return "###CORRUPTED_EVENT###"

    return base


def generate_backfill_events(hours_back: int = 24, events_per_hour: int = 40):
    """
    Generates events spread evenly across the last `hours_back` hours so a
    fresh demo run has a full diurnal pattern to show immediately, instead
    of the dashboard only ever seeing whatever narrow hour window the live
    producer happened to run during.
    """
    now = datetime.now(pytz.utc)
    events = []
    for h in range(hours_back):
        hour_start = now - timedelta(hours=h)
        for _ in range(events_per_hour):
            event_dt = hour_start - timedelta(minutes=random.randint(0, 59), seconds=random.randint(0, 59))
            if random.random() < 0.7:
                events.append(generate_clean_event(event_dt))
            else:
                events.append(generate_dirty_event(event_dt))
    random.shuffle(events)
    return events


def run():
    """Main producer loop — connects to Kafka and runs forever. Kept out of
    module scope so this file can be imported (e.g. by tests) without
    connecting to a broker or blocking.

    Set BACKFILL_HOURS (default 0) to seed historical events across the
    last N hours before switching to the live loop, e.g.:
        BACKFILL_HOURS=24 python traffic_dirty_producer.py
    """
    producer = KafkaProducer(
        bootstrap_servers="localhost:29092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    backfill_hours = int(os.getenv("BACKFILL_HOURS", "0"))
    if backfill_hours > 0:
        print(f"Backfilling {backfill_hours}h of historical events...")
        for event in generate_backfill_events(hours_back=backfill_hours):
            if isinstance(event, str):
                producer.send("traffic-topic", value={"raw": event})
            else:
                producer.send("traffic-topic", value=event)
        producer.flush()
        print("Backfill complete. Switching to live stream.")

    while True:

        if random.random() < 0.7:
            event = generate_clean_event()
        else:
            event = generate_dirty_event()

        if isinstance(event, str):
            producer.send("traffic-topic", value={"raw": event})
            print("CORRUPT EVENT SENT")
        else:
            producer.send("traffic-topic", value=event)
            print(event)

        time.sleep(random.uniform(0.5, 1.5))


if __name__ == "__main__":
    run()
