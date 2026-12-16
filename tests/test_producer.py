"""
Unit tests for producer/traffic_dirty_producer.py's pure event-generation
logic. Does NOT require a running Kafka broker — traffic_dirty_producer.py
defers the KafkaProducer connection into run(), so importing the module
just gives us the generator functions.
"""

import random
from datetime import datetime, timedelta

import pytz

from producer import traffic_dirty_producer as producer


def setup_function():
    random.seed(123)
    producer.event_cache.clear()


REQUIRED_FIELDS = {
    "vehicle_id",
    "vehicle_type",
    "road_id",
    "city_zone",
    "direction",
    "speed",
    "congestion_level",
    "weather",
    "incident_flag",
    "lat",
    "lon",
    "event_time",
}


def test_clean_event_has_all_required_fields():
    event = producer.generate_clean_event()
    assert REQUIRED_FIELDS.issubset(event.keys())


def test_clean_event_speed_is_plausible():
    # Speed is now derived from the road's real speed limit minus a
    # congestion drag plus sensor noise (not an independent random draw),
    # so this checks it lands in a broad but sane band rather than an exact
    # range.
    for _ in range(300):
        event = producer.generate_clean_event()
        assert 0 < event["speed"] <= 110


def test_clean_event_congestion_in_range():
    for _ in range(200):
        event = producer.generate_clean_event()
        assert 1 <= event["congestion_level"] <= 5


def test_clean_event_road_and_zone_are_valid():
    event = producer.generate_clean_event()
    assert event["road_id"] in producer.ROAD_IDS
    assert event["city_zone"] in producer.ZONE_IDS
    assert event["weather"] in producer.WEATHER


def test_clean_event_vehicle_type_is_valid():
    event = producer.generate_clean_event()
    assert event["vehicle_type"] in producer.VEHICLE_TYPES


def test_clean_event_direction_is_valid():
    event = producer.generate_clean_event()
    assert event["direction"] in ("INBOUND", "OUTBOUND")


def test_clean_event_incident_flag_is_valid():
    event = producer.generate_clean_event()
    assert event["incident_flag"] in producer.INCIDENT_TYPES


def test_clean_event_lat_lon_within_jitter_of_zone_centroid():
    event = producer.generate_clean_event()
    zone = producer.ZONE_BY_ID[event["city_zone"]]
    assert abs(event["lat"] - zone["lat"]) <= 0.015
    assert abs(event["lon"] - zone["lon"]) <= 0.015


def test_clean_event_timestamp_is_recent_utc():
    event = producer.generate_clean_event()
    ts = datetime.fromisoformat(event["event_time"])
    now = datetime.now(pytz.utc)
    assert (now - ts).total_seconds() < 5


def test_am_peak_hour_is_inbound_heavy():
    am_peak = datetime(2026, 8, 14, 3, 30, tzinfo=pytz.utc)  # 09:00 IST
    directions = [
        producer.generate_clean_event(am_peak)["direction"] for _ in range(300)
    ]
    inbound_share = directions.count("INBOUND") / len(directions)
    assert inbound_share > 0.55


def test_pm_peak_hour_is_outbound_heavy():
    pm_peak = datetime(2026, 8, 14, 13, 0, tzinfo=pytz.utc)  # 18:30 IST
    directions = [
        producer.generate_clean_event(pm_peak)["direction"] for _ in range(300)
    ]
    outbound_share = directions.count("OUTBOUND") / len(directions)
    assert outbound_share > 0.55


def test_night_hour_has_low_congestion():
    night = datetime(2026, 8, 14, 20, 30, tzinfo=pytz.utc)  # 02:00 IST
    levels = [
        producer.generate_clean_event(night)["congestion_level"] for _ in range(300)
    ]
    assert sum(levels) / len(levels) < 2.5


def test_peak_hour_has_higher_congestion_than_night():
    night = datetime(2026, 8, 14, 20, 30, tzinfo=pytz.utc)  # 02:00 IST
    am_peak = datetime(2026, 8, 14, 3, 30, tzinfo=pytz.utc)  # 09:00 IST
    night_avg = (
        sum(
            producer.generate_clean_event(night)["congestion_level"] for _ in range(300)
        )
        / 300
    )
    peak_avg = (
        sum(
            producer.generate_clean_event(am_peak)["congestion_level"]
            for _ in range(300)
        )
        / 300
    )
    assert peak_avg > night_avg


def test_storm_weather_increases_waterlogging_likelihood():
    events = [producer.generate_clean_event() for _ in range(500)]
    storm_events = [e for e in events if e["weather"] == "STORM"]
    clear_events = [e for e in events if e["weather"] == "CLEAR"]
    if storm_events and clear_events:
        storm_waterlogging = sum(
            1 for e in storm_events if e["incident_flag"] == "WATERLOGGING"
        ) / len(storm_events)
        clear_waterlogging = sum(
            1 for e in clear_events if e["incident_flag"] == "WATERLOGGING"
        ) / len(clear_events)
        assert storm_waterlogging >= clear_waterlogging


def test_null_speed_dirty_event():
    events = [producer.generate_dirty_event() for _ in range(400)]
    null_speed_events = [
        e for e in events if isinstance(e, dict) and e.get("speed") is None
    ]
    assert len(null_speed_events) > 0


def test_negative_speed_dirty_event():
    events = [producer.generate_dirty_event() for _ in range(400)]
    negative = [
        e
        for e in events
        if isinstance(e, dict) and isinstance(e.get("speed"), int) and e["speed"] < 0
    ]
    assert any(e["speed"] == -40 for e in negative)


def test_extreme_speed_dirty_event():
    events = [producer.generate_dirty_event() for _ in range(400)]
    extreme = [e for e in events if isinstance(e, dict) and e.get("speed") == 420]
    assert len(extreme) > 0


def test_wrong_datatype_dirty_event():
    events = [producer.generate_dirty_event() for _ in range(400)]
    wrong_type = [e for e in events if isinstance(e, dict) and e.get("speed") == "FAST"]
    assert len(wrong_type) > 0


def test_schema_drift_dirty_event_adds_unexpected_field():
    events = [producer.generate_dirty_event() for _ in range(400)]
    drifted = [e for e in events if isinstance(e, dict) and "road_condition" in e]
    assert len(drifted) > 0
    assert all(
        e["road_condition"] in ("GOOD", "BAD", "UNDER_CONSTRUCTION") for e in drifted
    )


def test_corrupt_json_dirty_event_is_a_string_sentinel():
    events = [producer.generate_dirty_event() for _ in range(400)]
    corrupt = [e for e in events if isinstance(e, str)]
    assert len(corrupt) > 0
    assert all(e == "###CORRUPTED_EVENT###" for e in corrupt)


def test_future_event_timestamp_is_ahead_of_now():
    events = [producer.generate_dirty_event() for _ in range(500)]
    future_events = [
        e
        for e in events
        if isinstance(e, dict)
        and datetime.fromisoformat(e["event_time"]) > datetime.now(pytz.utc)
    ]
    assert len(future_events) > 0


def test_late_event_timestamp_is_behind_now():
    events = [producer.generate_dirty_event() for _ in range(500)]
    late_events = [
        e
        for e in events
        if isinstance(e, dict)
        and (
            datetime.now(pytz.utc) - datetime.fromisoformat(e["event_time"])
        ).total_seconds()
        > 300
    ]
    assert len(late_events) > 0


def test_event_cache_is_bounded():
    # deque(maxlen=500) should never exceed 500 even after heavy generation
    for _ in range(1500):
        producer.sample(dirty_rate=0)
    assert len(producer.event_cache) <= 500


def test_backfill_events_spread_across_requested_hours():
    events = list(
        producer.generate_backfill_events(hours_back=6, events_per_hour=5, dirty_rate=0)
    )
    assert len(events) == 30
    dict_events = [e for e in events if isinstance(e, dict)]
    timestamps = [datetime.fromisoformat(e["event_time"]) for e in dict_events]
    now = datetime.now(pytz.utc)
    oldest = min(timestamps)
    assert (now - oldest) >= timedelta(hours=5)


def test_unique_and_mapped():
    events = [producer.generate_clean_event() for _ in range(500)]
    assert len({e["event_id"] for e in events}) == 500
    assert all(producer.ROAD_ZONES[e["road_id"]] == e["city_zone"] for e in events)


def test_actual_duplicate(monkeypatch):
    event = producer.sample(dirty_rate=0)
    monkeypatch.setattr(producer, "DIRTY_TYPE_WEIGHTS", {"duplicate_event": 1})
    assert producer.encode(producer.sample(dirty_rate=1)) == producer.encode(event)
    monkeypatch.setattr(producer, "DIRTY_TYPE_WEIGHTS", {"corrupt_json": 1})
    assert producer.encode(producer.sample(dirty_rate=1)) == b"###CORRUPTED_EVENT###"
