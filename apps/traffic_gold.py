"""Additive per-batch measures. Merge sums and counts before taking averages."""

import json
import os
from collections import Counter

from apps.reference_data import ROAD_BY_ID

MEASURES = ("count", "speed_sum", "congestion_sum", "violations", "inbound")
DISTRIBUTIONS = ("vehicles", "incidents", "incident_congestion")


def check_recovery(root, topic):
    """Check the pinned Spark checkpoint and Delta log before reusing batch IDs."""
    checkpoint = root / "checkpoint"
    snapshot = root / "snapshot.json"
    logs = sorted((root / "bronze" / "_delta_log").glob("[0-9]*.json"))
    offsets = [
        int(p.name) for p in (checkpoint / "offsets").glob("*") if p.name.isdigit()
    ]
    if not logs and not snapshot.exists():
        return
    if not logs or not offsets or not (checkpoint / "metadata").is_file():
        raise RuntimeError(
            "Incomplete Bronze/checkpoint pair. Restore the full data directory."
        )
    batch = max(offsets)
    source = (checkpoint / "offsets" / str(batch)).read_text().splitlines()[-1]
    if topic not in json.loads(source):
        raise RuntimeError(
            "Kafka topic differs from checkpoint. Use a separate DATA_DIR."
        )
    published = json.loads(snapshot.read_bytes())["batch"] if snapshot.exists() else -1
    # Only the newest transaction may still be waiting for its snapshot and commit.
    for log in logs[-2:]:
        with log.open() as stream:
            txn = next((a["txn"] for a in map(json.loads, stream) if "txn" in a), None)
        if not txn:
            continue
        version = txn["version"]
        pending = (
            version == batch and not (checkpoint / "commits" / str(batch)).exists()
        )
        if (
            version > batch
            or published > batch
            or (version > published and not pending)
        ):
            raise RuntimeError(
                "Checkpoint, Bronze and snapshot disagree. Restore the full data directory."
            )


def bucket(row):
    return {
        **{k: row[k] for k in ("hour_start", "road_id", "city_zone", "weather")},
        **dict.fromkeys(MEASURES, 0),
        **{k: Counter() for k in DISTRIBUTIONS},
    }


def aggregate(events):
    groups = {}
    for e in events:
        key = (e["hour_start"], e["road_id"], e["weather"])
        if key not in groups:
            groups[key] = bucket(e)
        b = groups[key]
        b["count"] += 1
        b["speed_sum"] += e["speed"]
        b["congestion_sum"] += e["congestion_level"]
        b["violations"] += int(e["speed"] > ROAD_BY_ID[e["road_id"]]["speed_limit"])
        b["inbound"] += int(e["direction"] == "INBOUND")
        b["vehicles"][e["vehicle_type"]] += 1
        b["incidents"][e["incident_flag"]] += 1
        b["incident_congestion"][e["incident_flag"]] += e["congestion_level"]
    for group in groups.values():
        for key in DISTRIBUTIONS:
            group[key] = dict(group[key])
    return list(groups.values())


def publish(path, batch, groups, valid, rejected, ingested, started, finished):
    if path.exists():
        previous = json.loads(path.read_bytes())
    else:
        # A missing file is normal only before the first nonempty batch completes.
        # Check here too in case the snapshot disappeared while Spark was running.
        check_recovery(path.parent, (valid or rejected)[0].get("topic"))
        previous = {}
    if batch <= previous.get("batch", -1):
        return
    merged = {}
    for row in previous.get("groups", []) + groups:
        key = (row["hour_start"], row["road_id"], row["weather"])
        if key[0] < finished - 49 * 3600:
            continue
        if key not in merged:
            merged[key] = bucket(row)
        for name in MEASURES:
            merged[key][name] += row[name]
        for name in DISTRIBUTIONS:
            merged[key][name].update(row[name])
    reasons = Counter(previous.get("reasons", {}))
    reasons.update(r["reason"] for r in rejected)
    size = len(valid) + len(rejected)
    snapshot = dict(
        batch=batch,
        groups=list(merged.values()),
        reasons=reasons,
        valid=previous.get("valid", 0) + len(valid),
        late=previous.get("late", 0) + sum(r["late"] for r in valid + rejected),
        ingested=ingested,
        processed=finished,
        duration=finished - started,
        size=size,
        throughput=size / (finished - previous["processed"])
        if previous.get("processed", finished) < finished
        else None,
    )
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(snapshot, separators=(",", ":")))
    os.replace(tmp, path)
