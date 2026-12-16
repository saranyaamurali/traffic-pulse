from dashboard import dashboard as ui


def test_empty_and_weighted(tmp_path, monkeypatch):
    monkeypatch.setattr(ui, "PATH", tmp_path / "missing.json")
    assert "Waiting" in ui.update("Overview", 24, "All", "All", 0)[0].children
    assert (
        ui.average(
            [dict(count=1, speed_sum=10), dict(count=3, speed_sum=90)], "speed_sum"
        )
        == 25
    )
    assert "No accepted" in ui.traffic([], True).children


def test_tabs_and_filters(tmp_path, monkeypatch):
    import json
    import time

    from apps.traffic_gold import aggregate, publish
    from apps.traffic_silver import validate
    from producer.traffic_dirty_producer import generate_clean_event

    now = time.time()
    path = tmp_path / "snapshot.json"
    monkeypatch.setattr(ui, "PATH", path)
    event, reason = validate(json.dumps(generate_clean_event()), now)
    assert reason is None
    publish(path, 1, aggregate([event]), [event], [], now, now, now + 1)
    for tab in ui.SECTIONS:
        body, _, style = ui.update(tab, 24, event["city_zone"], event["weather"], 0)
        assert "No accepted" not in str(body)
        assert bool(style) == (tab in ui.SECTIONS[2:])
    assert "No accepted" in str(ui.update("Overview", 6, "UNMATCHED", "All", 0)[0])


def test_freshness_and_unrounded_ranking(monkeypatch):
    monkeypatch.setenv("BATCH_SECONDS", "45")
    s = dict(
        valid=1,
        reasons={},
        processed=1000,
        ingested=995,
        duration=4,
        throughput=None,
        batch=1,
        size=1,
    )
    assert "Recent" in str(ui.monitoring(s, False, 1134))
    assert "Stale or idle" in str(ui.monitoring(s, False, 1135))
    common = dict(
        hour_start=1000,
        count=1000,
        speed_sum=30000,
        violations=0,
        vehicles={"CAR": 1000},
        incidents={"NONE": 1000},
    )
    view = ui.traffic(
        [
            dict(common, city_zone="ADYAR", congestion_sum=3496),
            dict(common, city_zone="GUINDY", congestion_sum=3499),
        ],
        True,
    )
    assert view.children[0].children[-1].children[1].children == "Guindy"
    assert view.children[-1].children[2].children[1].children == 0


def test_second_launcher_does_not_stop_running_pipeline(monkeypatch):
    import pytest

    import run_pipeline

    monkeypatch.setattr(run_pipeline, "spark_running", lambda: True)
    monkeypatch.setattr(run_pipeline, "compose", lambda *args: pytest.fail(str(args)))
    with pytest.raises(RuntimeError, match="already running"):
        run_pipeline.main()
