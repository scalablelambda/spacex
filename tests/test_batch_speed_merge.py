# Unit tests for batch, speed windows, and serving merge

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from batch.spark_batch_job import (
    build_views,
    map_launch,
    reduce_pairs,
    run_mapreduce_parallel,
    run_mapreduce_sequential,
)
from common.spacex_client import fetch_launches, normalize_launch_event
from config import settings
from serving.merge import merge_views
from speed.stream_processor import SlidingWindowEngine, persist_speed_views


def _sample_events(n: int = 50) -> list[dict]:
    launches = fetch_launches(force_sample=True)
    return [normalize_launch_event(L) for L in launches[:n]]


def test_sample_data_exists():
    assert settings.SAMPLE_LAUNCHES_PATH.exists()
    data = json.loads(settings.SAMPLE_LAUNCHES_PATH.read_text(encoding="utf-8"))
    assert len(data) >= 50


def test_normalize_fields():
    launches = fetch_launches(force_sample=True)
    ev = normalize_launch_event(launches[0], event_ts=123.0)
    assert ev["event_ts"] == 123.0
    assert "rocket_name" in ev
    assert "success" in ev


def test_mapreduce_counts_consistent():
    events = _sample_events(80)
    views_s, _ = run_mapreduce_sequential(events)
    views_p, _ = run_mapreduce_parallel(events, workers=2)
    assert views_s["summary"]["total_launches"] == len(events)
    assert views_s["summary"]["total_launches"] == views_p["summary"]["total_launches"]
    assert views_s["summary"]["successes"] == views_p["summary"]["successes"]
    assert views_s["summary"]["success_rate"] == views_p["summary"]["success_rate"]


def test_map_reduce_manual():
    events = _sample_events(10)
    pairs = []
    for e in events:
        pairs.extend((k, int(v)) for k, v in map_launch(e))
    counts = reduce_pairs(pairs)
    views = build_views(counts)
    assert views["summary"]["total_launches"] == 10


def test_sliding_windows():
    engine = SlidingWindowEngine(windows_sec={"1m": 60, "5m": 300, "15m": 900})
    now = time.time()
    for i in range(20):
        engine.add(
            {
                "event_ts": now - (19 - i),
                "success": i % 4 != 0,
                "rocket_name": "Falcon 9" if i % 2 == 0 else "Falcon Heavy",
            },
            now=now,
        )
    views = engine.compute_views(now)
    assert views["windows"]["1m"]["event_count"] == 20
    assert views["windows"]["5m"]["event_count"] == 20
    assert views["windows"]["15m"]["event_count"] == 20
    assert views["windows"]["1m"]["top_rockets"]


def test_window_eviction():
    engine = SlidingWindowEngine(windows_sec={"1m": 60})
    now = time.time()
    engine.add({"event_ts": now - 120, "success": True, "rocket_name": "Old"}, now=now)
    engine.add({"event_ts": now - 10, "success": True, "rocket_name": "New"}, now=now)
    views = engine.compute_views(now)
    # Only the event within 1m should remain for that window
    assert views["windows"]["1m"]["event_count"] == 1
    assert views["windows"]["1m"]["by_rocket"].get("New") == 1


def test_merge_serving(tmp_path=None):
    events = _sample_events(40)
    views_b, _ = run_mapreduce_sequential(events)
    # Write batch latest for anomaly/merge loaders
    settings.LOCAL_BATCH_OUT.mkdir(parents=True, exist_ok=True)
    (settings.LOCAL_BATCH_OUT / "latest.json").write_text(
        json.dumps(views_b), encoding="utf-8"
    )

    engine = SlidingWindowEngine()
    now = time.time()
    for e in events:
        e = dict(e)
        e["event_ts"] = now
        engine.add(e, now=now)
    speed = engine.compute_views(now)
    persist_speed_views(speed, mode="local")

    merged = merge_views(batch=views_b, speed=speed)
    assert merged["layer"] == "serving"
    assert merged["batch"]["available"] is True
    assert merged["speed"]["available"] is True
    assert "q1_historical_success_rate" in merged["real_time_questions"]
    assert merged["real_time_questions"]["q2_launches_last_5_minutes"] == 40
