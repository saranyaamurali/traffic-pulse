"""Opt in only on an isolated, idle Compose stack."""

import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from producer.traffic_dirty_producer import encode, generate_clean_event


@pytest.mark.skipif(
    os.getenv("PULSE_INTEGRATION") != "1", reason="requires isolated Compose stack"
)
def test_restart_and_quarantine():
    from kafka import KafkaProducer

    topic = os.environ["TRAFFIC_TOPIC"]
    path = Path(os.environ["DATA_DIR"]) / "snapshot.json"

    def snapshot():
        return (
            json.loads(path.read_bytes())
            if path.exists()
            else {"valid": 0, "reasons": {}}
        )

    def count(s):
        return s["valid"] + sum(s["reasons"].values())

    def wait_for(n):
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            s = snapshot()
            if count(s) >= n:
                assert count(s) == n
                return s
            time.sleep(2)
        pytest.fail("No complete batch. Inspect docker compose logs spark")

    before = snapshot()
    p = KafkaProducer(
        bootstrap_servers="127.0.0.1:" + os.getenv("KAFKA_PORT", "29092"),
        api_version_auto_timeout_ms=15000,
    )
    event = encode(generate_clean_event())
    try:
        p.send(topic, event).get(timeout=30)
        first = wait_for(count(before) + 1)
        assert first["valid"] == before["valid"] + 1
        subprocess.run(["docker", "compose", "restart", "spark"], check=True)
        for payload in (event, b"{", encode(generate_clean_event())):
            p.send(topic, payload).get(timeout=30)
        after = wait_for(count(first) + 3)
        assert after["valid"] == first["valid"] + 1
        for reason in ("duplicate", "malformed_json"):
            assert after["reasons"][reason] == first["reasons"].get(reason, 0) + 1
        for table in ("bronze", "quarantine", "silver", "fact_traffic", "hourly"):
            assert any((path.parent / table / "_delta_log").glob("*.json"))
    finally:
        p.close()
