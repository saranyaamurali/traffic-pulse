import json
import os
import random
import time
from collections import deque
from datetime import datetime, timedelta
from uuid import uuid4

import pytz

from apps.reference_data import (
    INCIDENT_TYPES,
    ROAD_BY_ID,
    ROAD_IDS,
    ROAD_ZONES,
    VEHICLE_TYPE_WEIGHTS,
    VEHICLE_TYPES,
    WEATHER,
    WEATHER_WEIGHTS,
    ZONE_BY_ID,
)
from apps.reference_data import ZONE_IDS as ZONE_IDS

IST = pytz.timezone("Asia/Kolkata")

event_cache = deque(
    maxlen=500
)  # bounded so a long-running producer doesn't leak memory

# Weighted so common real-world failure modes (sensor dropout, GPS noise) show
# up far more often than rare ones (a fully corrupted payload), instead of
# every corruption type being equally likely.
DIRTY_TYPE_WEIGHTS = {
    "missing_field": 0.06,
    "null_speed": 0.16,
    "negative_speed": 0.08,
    "extreme_speed": 0.08,
    "duplicate_event": 0.15,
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

    vid = str(uuid4())

    road_id = random.choice(ROAD_IDS)
    road = ROAD_BY_ID[road_id]
    zone_id = ROAD_ZONES[road_id]
    zone = ZONE_BY_ID[zone_id]
    weather = _weighted_choice(WEATHER, WEATHER_WEIGHTS)
    incident = _incident_for_weather(weather)

    congestion = _diurnal_congestion_level(hour_ist)
    if weather == "STORM" or (weather == "RAIN" and random.random() < 0.5):
        congestion = min(5, congestion + 1)
    if incident != "NONE":
        congestion = min(5, congestion + random.choice([1, 2]))

    # Speed derived from the road's model speed limit, pulled down by
    # congestion, plus a little sensor noise — not an independent random draw.
    congestion_drag = (congestion - 1) / 5.0  # 0.0 (free flow) .. 0.8 (gridlock)
    base_speed = road["speed_limit"] * (1 - 0.65 * congestion_drag)
    speed = max(2, int(random.gauss(base_speed, 6)))

    # Small jitter around the zone centroid so points don't all stack exactly
    lat = round(zone["lat"] + random.uniform(-0.01, 0.01), 6)
    lon = round(zone["lon"] + random.uniform(-0.01, 0.01), 6)

    return {
        "event_id": str(uuid4()),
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
        "event_time": event_dt.isoformat(),
    }


def generate_dirty_event(event_dt: datetime = None):

    dirty_type = _weighted_choice(
        list(DIRTY_TYPE_WEIGHTS.keys()), list(DIRTY_TYPE_WEIGHTS.values())
    )

    base = generate_clean_event(event_dt)

    if dirty_type == "null_speed":
        base["speed"] = None

    elif dirty_type == "negative_speed":
        base["speed"] = -40

    elif dirty_type == "extreme_speed":
        base["speed"] = 420

    elif dirty_type == "duplicate_event" and event_cache:
        return random.choice(event_cache).copy()
    elif dirty_type == "missing_field":
        del base["vehicle_id"]

    elif dirty_type == "late_event":
        ref = event_dt or datetime.now(pytz.utc)
        base["event_time"] = (
            ref - timedelta(minutes=random.randint(10, 120))
        ).isoformat()

    elif dirty_type == "future_event":
        base["event_time"] = (
            datetime.now(pytz.utc) + timedelta(minutes=random.randint(5, 60))
        ).isoformat()

    elif dirty_type == "wrong_datatype":
        base["speed"] = "FAST"

    elif dirty_type == "schema_drift":
        base["road_condition"] = random.choice(["GOOD", "BAD", "UNDER_CONSTRUCTION"])

    elif dirty_type == "corrupt_json":
        return "###CORRUPTED_EVENT###"

    return base


def sample(event_dt=None, dirty_rate=0.3):
    if random.random() < dirty_rate:
        return generate_dirty_event(event_dt)
    event = generate_clean_event(event_dt)
    event_cache.append(event.copy())
    return event


def generate_backfill_events(hours_back=24, events_per_hour=40, dirty_rate=0.3):
    now = datetime.now(pytz.utc)
    for h in reversed(range(hours_back)):
        for _ in range(events_per_hour):
            yield sample(
                now - timedelta(hours=h, seconds=random.randrange(3600)), dirty_rate
            )


def encode(event):
    return (event if isinstance(event, str) else json.dumps(event)).encode()


def run():
    from kafka import KafkaProducer

    rate = float(os.getenv("EVENTS_PER_SECOND", "1"))
    dirty = float(os.getenv("DIRTY_RATE", "0.3"))
    if not 0 < rate <= 1000 or not 0 <= dirty <= 1:
        raise ValueError("Check EVENTS_PER_SECOND and DIRTY_RATE")
    topic = os.getenv("TRAFFIC_TOPIC", "traffic-topic")
    producer = KafkaProducer(
        api_version_auto_timeout_ms=15000,
        bootstrap_servers="127.0.0.1:" + os.getenv("KAFKA_PORT", "29092"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        value_serializer=encode,
    )
    try:
        print(json.dumps(dict(action="publishing", topic=topic, rate=rate)), flush=True)
        for event in generate_backfill_events(
            int(os.getenv("BACKFILL_HOURS", "0")),
            int(os.getenv("BACKFILL_PER_HOUR", "40")),
            dirty,
        ):
            producer.send(topic, event).get(timeout=30)
        while True:
            start = time.monotonic()
            producer.send(topic, sample(dirty_rate=dirty)).get(timeout=30)
            time.sleep(max(0, 1 / rate - (time.monotonic() - start)))
    except KeyboardInterrupt:
        print(json.dumps(dict(action="stopped")))
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    run()
