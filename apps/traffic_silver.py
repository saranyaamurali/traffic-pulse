"""Strict validation on the bounded Kafka micro-batch. All clocks are epoch seconds."""

import json
from datetime import datetime, timedelta, timezone
from math import isfinite

from apps.reference_data import INCIDENT_TYPES, ROAD_ZONES, VEHICLE_TYPES, WEATHER

IST = timezone(timedelta(hours=5, minutes=30), "Asia/Kolkata")
FIELDS = set(
    "event_id vehicle_id vehicle_type road_id city_zone direction speed congestion_level weather incident_flag lat lon event_time".split()
)
ENUMS = dict(
    vehicle_type=VEHICLE_TYPES,
    weather=WEATHER,
    incident_flag=INCIDENT_TYPES,
    direction=("INBOUND", "OUTBOUND"),
    road_id=ROAD_ZONES,
)


def invalid_constant(value):
    raise ValueError(value)


def validate(raw, ingested):
    try:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8")
        event = json.loads(raw, parse_constant=invalid_constant)
    except (ValueError, TypeError, RecursionError):
        return {}, "malformed_json"
    if not isinstance(event, dict):
        return {}, "invalid_schema"
    for key in sorted(FIELDS):
        if event.get(key) is None or (
            isinstance(event[key], str) and not event[key].strip()
        ):
            return {}, "missing_" + key
    if event.keys() - FIELDS:
        return {}, "schema_drift"
    for key in FIELDS - {"speed", "lat", "lon", "congestion_level"}:
        if not isinstance(event[key], str):
            return {}, "invalid_type"
        try:
            event[key].encode("utf-8")
        except UnicodeEncodeError:
            return {}, "malformed_json"
    for key, values in ENUMS.items():
        if event[key] not in values:
            return {}, "invalid_" + key
    if event["city_zone"] != ROAD_ZONES[event["road_id"]]:
        return {}, "zone_mismatch"
    for key, bound in (("lat", 90), ("lon", 180)):
        x = event[key]
        if type(x) not in (float, int) or not -bound <= x <= bound or not isfinite(x):
            return {}, "invalid_coordinates"
        event[key] = float(x)
    if type(event["speed"]) is not int or not 0 <= event["speed"] <= 160:
        return {}, "invalid_speed"
    if (
        type(event["congestion_level"]) is not int
        or not 1 <= event["congestion_level"] <= 5
    ):
        return {}, "invalid_congestion"
    try:
        ts = datetime.fromisoformat(event.pop("event_time").replace("Z", "+00:00"))
        if ts.tzinfo is None:
            return {}, "invalid_timestamp"
        local = ts.astimezone(IST)
        event["event_ts"] = ts.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return {}, "invalid_timestamp"
    age = ingested - ts.timestamp()
    event["late"] = age > 600
    if age < -60:
        return event, "future_timestamp"
    if age > 48 * 3600:
        return event, "too_late"
    speed = event["speed"]
    event.update(
        hour=local.hour,
        peak_flag=int(8 <= local.hour <= 10 or 17 <= local.hour <= 20),
        speed_band="LOW" if speed < 30 else "MEDIUM" if speed < 70 else "HIGH",
        hour_start=int(local.replace(minute=0, second=0, microsecond=0).timestamp()),
    )
    return event, None


def classify(rows, lookup):
    parsed = [
        (r, *validate(r.get("raw_bytes", r["raw_json"]), r["ingested"])) for r in rows
    ]
    seen = lookup({e["event_id"] for _, e, reason in parsed if not reason})
    valid, rejected = [], []
    for row, event, reason in parsed:
        if not reason and event["event_id"] in seen:
            reason = "duplicate"
        if reason:
            rejected.append(dict(row, reason=reason, late=event.get("late", False)))
        else:
            seen.add(event["event_id"])
            valid.append(dict(row, **event))
    return valid, rejected
