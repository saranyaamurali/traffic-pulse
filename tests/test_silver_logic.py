import json
from datetime import datetime, timedelta, timezone

import pytest

from apps.traffic_gold import aggregate, publish
from apps.traffic_silver import classify, validate
from producer.traffic_dirty_producer import generate_clean_event

NOW = datetime(2026, 8, 14, 3, 30, tzinfo=timezone.utc)


def raw(**updates):
    return json.dumps(dict(generate_clean_event(NOW), **updates))


@pytest.mark.parametrize(
    "payload,reason",
    [
        ("{", "malformed_json"),
        ("null", "invalid_schema"),
        ("[]", "invalid_schema"),
        ('{"speed":NaN}', "malformed_json"),
        ("{}", "missing_city_zone"),
    ],
)
def test_schema(payload, reason):
    assert validate(payload, NOW.timestamp())[1] == reason


@pytest.mark.parametrize(
    "key,value,reason",
    [
        ("event_id", None, "missing_event_id"),
        ("vehicle_id", " ", "missing_vehicle_id"),
        ("speed", None, "missing_speed"),
        ("speed", -1, "invalid_speed"),
        ("speed", 161, "invalid_speed"),
        ("speed", True, "invalid_speed"),
        ("speed", "30", "invalid_speed"),
        ("speed", 10.2, "invalid_speed"),
        ("event_time", "yesterday", "invalid_timestamp"),
        ("event_time", "2026-01-01", "invalid_timestamp"),
        ("road_condition", "BAD", "schema_drift"),
        ("lat", 91, "invalid_coordinates"),
        ("vehicle_type", {}, "invalid_type"),
        ("weather", "HAIL", "invalid_weather"),
        ("congestion_level", 0, "invalid_congestion"),
        ("city_zone", "UNKNOWN", "zone_mismatch"),
    ],
)
def test_rejection(key, value, reason):
    assert validate(raw(**{key: value}), NOW.timestamp())[1] == reason


@pytest.mark.parametrize(
    "seconds,reason,late",
    [
        (-61, "future_timestamp", False),
        (-60, None, False),
        (600, None, False),
        (601, None, True),
        (172800, None, True),
        (172801, "too_late", True),
    ],
)
def test_age(seconds, reason, late):
    e, actual = validate(
        raw(event_time=(NOW - timedelta(seconds=seconds)).isoformat()), NOW.timestamp()
    )
    assert actual == reason and e["late"] == late


@pytest.mark.parametrize(
    "speed,band",
    [
        (0, "LOW"),
        (29, "LOW"),
        (30, "MEDIUM"),
        (69, "MEDIUM"),
        (70, "HIGH"),
        (160, "HIGH"),
    ],
)
def test_ist_and_speed(speed, band):
    e, reason = validate(raw(speed=speed), NOW.timestamp())
    assert reason is None
    assert (e["hour"], e["peak_flag"], e["speed_band"]) == (9, 1, band)
    assert validate(raw(), NOW.timestamp())[0]["hour_start"] == int(NOW.timestamp())


def test_idempotent_outputs(tmp_path):
    event = raw(speed=30)
    other = dict(json.loads(event), event_id="second", speed=60)
    rows = [
        dict(raw_json=v, offset=i, ingested=NOW.timestamp())
        for i, v in enumerate([event, event, "bad", json.dumps(other)])
    ]
    good, bad = classify(rows, lambda ids: set())
    assert [e["offset"] for e in good] == [0, 3]
    assert [(e["reason"], e["raw_json"]) for e in bad] == [
        ("duplicate", event),
        ("malformed_json", "bad"),
    ]
    assert classify(rows, lambda ids: ids)[0] == []
    groups = aggregate(good)
    assert len(groups) == 1 and groups[0]["speed_sum"] == 90
    path = tmp_path / "snapshot.json"
    for batch in (0, 0, 1, 0):
        publish(
            path,
            batch,
            groups,
            good,
            bad,
            NOW.timestamp(),
            NOW.timestamp(),
            NOW.timestamp() + batch + 1,
        )
    s = json.loads(path.read_bytes())
    assert s["valid"] == 4 and s["groups"][0]["speed_sum"] == 180
    assert s["reasons"] == {"duplicate": 2, "malformed_json": 2}
    assert s["throughput"] == 4


def test_invalid_wire_bytes_do_not_become_valid_replacement_characters():
    payload = raw(event_id="replace_me").encode().replace(b"replace_me", b"\xff")
    row = dict(
        raw_bytes=payload,
        raw_json=payload.decode(errors="replace"),
        ingested=NOW.timestamp(),
    )
    good, bad = classify([row], lambda ids: set())
    assert not good and bad[0]["reason"] == "malformed_json"
    assert validate(raw(event_id="\ud800"), NOW.timestamp())[1] == "malformed_json"


def test_recovery_requires_matching_checkpoint_and_published_state(tmp_path):
    from apps.traffic_gold import check_recovery

    log = tmp_path / "bronze" / "_delta_log"
    log.mkdir(parents=True)
    (log / "0000.json").write_text('{"txn":{"version":1}}')
    with pytest.raises(RuntimeError, match="checkpoint"):
        check_recovery(tmp_path, "audit")
    checkpoint = tmp_path / "checkpoint"
    (checkpoint / "offsets").mkdir(parents=True)
    (checkpoint / "metadata").touch()
    (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"audit":{"0":8}}')
    check_recovery(tmp_path, "audit")  # uncommitted first batch must replay
    with pytest.raises(RuntimeError, match="topic"):
        check_recovery(tmp_path, "other")
    (checkpoint / "commits").mkdir()
    (checkpoint / "commits" / "1").touch()
    with pytest.raises(RuntimeError, match="snapshot"):
        check_recovery(tmp_path, "audit")
    with pytest.raises(RuntimeError, match="snapshot"):
        publish(
            tmp_path / "snapshot.json",
            2,
            [],
            [],
            [{"topic": "audit", "reason": "malformed_json", "late": False}],
            10,
            11,
            12,
        )
    (tmp_path / "snapshot.json").write_text('{"batch":1}')
    check_recovery(tmp_path, "audit")
