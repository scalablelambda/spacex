# Edge-case tests: empty data, nulls, bad JSON, window boundaries, merge gaps

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from batch.spark_batch_job import (
    build_views,
    load_events_from_raw,
    map_launch,
    reduce_pairs,
    run_batch,
    run_mapreduce_parallel,
    run_mapreduce_sequential,
)
from common.spacex_client import fetch_launches, normalize_launch_event
from config import settings
from serving.merge import merge_views, _interpret
from speed.stream_processor import (
    SlidingWindowEngine,
    persist_speed_views,
    read_new_jsonl_lines,
)


# ---------------------------------------------------------------------------
# Normalization / missing fields
# ---------------------------------------------------------------------------

def test_normalize_minimal_launch():
    # Only required-ish fields; everything else missing
    launch = {"id": "x1", "name": "Minimal"}
    ev = normalize_launch_event(launch, event_ts=1.0)
    assert ev["id"] == "x1"
    assert ev["rocket_name"] == "Unknown"
    assert ev["launchpad_name"] == "Unknown"
    assert ev["success"] is None
    assert ev["core_reused"] is False
    assert ev["crew_count"] == 0
    assert ev["failure_reason"] is None
    assert ev["event_ts"] == 1.0


def test_normalize_empty_cores_and_failures():
    launch = {
        "id": "x2",
        "name": "EmptyLists",
        "success": False,
        "cores": [],
        "failures": [],
        "crew": None,
        "payloads": None,
        "details": None,
    }
    ev = normalize_launch_event(launch)
    assert ev["core_reused"] is False
    assert ev["landing_success"] is None
    assert ev["failure_reason"] is None
    assert ev["crew_count"] == 0
    assert ev["payload_count"] == 0
    assert ev["details"] == ""


def test_normalize_long_details_truncated():
    launch = {
        "id": "x3",
        "name": "Long",
        "details": "A" * 2000,
        "cores": [{}],
        "failures": [{"reason": "boom"}],
    }
    ev = normalize_launch_event(launch)
    assert len(ev["details"]) == 500
    assert ev["failure_reason"] == "boom"


def test_normalize_null_success_upcoming():
    launch = {
        "id": "x4",
        "name": "Upcoming",
        "success": None,
        "upcoming": True,
        "date_utc": "2026-01-01T00:00:00.000Z",
        "rocket_name": "Starship",
        "cores": [{"reused": False, "landing_attempt": False}],
    }
    ev = normalize_launch_event(launch)
    assert ev["success"] is None
    assert ev["upcoming"] is True


# ---------------------------------------------------------------------------
# Batch / MapReduce edges
# ---------------------------------------------------------------------------

def test_batch_empty_events_raises():
    with pytest.raises(RuntimeError, match="No events"):
        run_batch(events=[], sequential=True)


def test_batch_single_event():
    events = [
        {
            "rocket_name": "Falcon 9",
            "success": True,
            "date_utc": "2020-01-01T00:00:00.000Z",
            "launchpad_region": "Florida",
            "launchpad_name": "KSC",
            "core_reused": False,
            "landing_attempt": True,
            "landing_success": True,
            "crew_count": 0,
        }
    ]
    views, _ = run_mapreduce_sequential(events)
    assert views["summary"]["total_launches"] == 1
    assert views["summary"]["success_rate"] == 1.0
    assert views["by_rocket"]["Falcon 9"]["total"] == 1


def test_batch_all_failures():
    events = [
        {
            "rocket_name": "Falcon 1",
            "success": False,
            "date_utc": "2006-01-01T00:00:00.000Z",
            "launchpad_region": "Marshall Islands",
            "launchpad_name": "Kwaj",
            "failure_reason": "engine failure",
            "core_reused": False,
            "landing_attempt": False,
            "crew_count": 0,
        }
        for _ in range(5)
    ]
    views, _ = run_mapreduce_sequential(events)
    assert views["summary"]["successes"] == 0
    assert views["summary"]["failures"] == 5
    assert views["summary"]["success_rate"] == 0.0
    assert views["failure_reasons"]["engine failure"] == 5


def test_batch_unknown_outcome_and_missing_year():
    events = [
        {
            "rocket_name": "Unknown",
            "success": None,
            "date_utc": "",
            "launchpad_region": None,
            "launchpad_name": None,
            "core_reused": False,
            "landing_attempt": False,
            "crew_count": 0,
        }
    ]
    pairs = []
    for e in events:
        pairs.extend((k, int(v)) for k, v in map_launch(e))
    counts = reduce_pairs(pairs)
    views = build_views(counts)
    assert views["summary"]["unknown_outcome"] == 1
    assert views["summary"]["success_rate"] is None or views["summary"]["successes"] == 0
    assert "unknown" in views["by_year"]


def test_batch_success_rate_none_when_zero_total():
    views = build_views({})
    assert views["summary"]["total_launches"] == 0
    assert views["summary"]["success_rate"] is None
    assert views["summary"]["landing_success_rate"] is None


def test_batch_parallel_workers_gt_records():
    # More workers than events should still be correct
    events = [
        {
            "rocket_name": f"R{i}",
            "success": True,
            "date_utc": "2021-06-01T00:00:00.000Z",
            "launchpad_region": "Florida",
            "launchpad_name": "SLC-40",
            "core_reused": True,
            "landing_attempt": True,
            "landing_success": True,
            "crew_count": 0,
        }
        for i in range(3)
    ]
    views_s, _ = run_mapreduce_sequential(events)
    views_p, _ = run_mapreduce_parallel(events, workers=16)
    assert views_s["summary"] == views_p["summary"]


def test_batch_mixed_success_null_false_true():
    events = [
        {"rocket_name": "F9", "success": True, "date_utc": "2019-01-01T00:00:00.000Z",
         "launchpad_region": "FL", "launchpad_name": "A", "core_reused": False,
         "landing_attempt": False, "crew_count": 0},
        {"rocket_name": "F9", "success": False, "date_utc": "2019-02-01T00:00:00.000Z",
         "launchpad_region": "FL", "launchpad_name": "A", "failure_reason": "x",
         "core_reused": False, "landing_attempt": False, "crew_count": 0},
        {"rocket_name": "F9", "success": None, "date_utc": "2019-03-01T00:00:00.000Z",
         "launchpad_region": "FL", "launchpad_name": "A", "core_reused": False,
         "landing_attempt": False, "crew_count": 0},
    ]
    views, _ = run_mapreduce_sequential(events)
    assert views["summary"]["total_launches"] == 3
    assert views["summary"]["successes"] == 1
    assert views["summary"]["failures"] == 1
    assert views["summary"]["unknown_outcome"] == 1
    # rate = successes / total including unknowns in denominator
    assert views["summary"]["success_rate"] == round(1 / 3, 4)


# ---------------------------------------------------------------------------
# Speed layer / sliding windows
# ---------------------------------------------------------------------------

def test_speed_empty_engine():
    engine = SlidingWindowEngine()
    views = engine.compute_views()
    assert views["processed_total"] == 0
    assert views["events_in_buffer"] == 0
    for name in ("1m", "5m", "15m"):
        assert views["windows"][name]["event_count"] == 0
        assert views["windows"][name]["success_rate"] is None


def test_speed_event_exactly_on_window_boundary():
    engine = SlidingWindowEngine(windows_sec={"1m": 60})
    now = 1_000_000.0
    # Exactly 60s old — cutoff is now-60, so ts >= cutoff includes boundary
    engine.add({"event_ts": now - 60, "success": True, "rocket_name": "Edge"}, now=now)
    engine.add({"event_ts": now - 60.001, "success": True, "rocket_name": "Out"}, now=now)
    views = engine.compute_views(now)
    assert views["windows"]["1m"]["event_count"] == 1
    assert views["windows"]["1m"]["by_rocket"].get("Edge") == 1


def test_speed_future_event_ts():
    # event_ts slightly in the future still counted (clock skew)
    engine = SlidingWindowEngine(windows_sec={"1m": 60})
    now = time.time()
    engine.add({"event_ts": now + 5, "success": True, "rocket_name": "Future"}, now=now)
    views = engine.compute_views(now)
    assert views["windows"]["1m"]["event_count"] == 1
    assert views["last_latency_ms"] == 0.0  # max(0, now - future) = 0


def test_speed_missing_event_ts_defaults_to_now():
    engine = SlidingWindowEngine(windows_sec={"1m": 60})
    now = time.time()
    engine.add({"success": False, "rocket_name": "NoTs"}, now=now)
    views = engine.compute_views(now)
    assert views["windows"]["1m"]["event_count"] == 1
    assert views["windows"]["1m"]["failure_count"] == 1


def test_speed_eviction_beyond_max_span():
    engine = SlidingWindowEngine(windows_sec={"1m": 60})
    now = time.time()
    # Far older than max_span (60+60)
    engine.add({"event_ts": now - 1000, "success": True, "rocket_name": "Ancient"}, now=now)
    views = engine.compute_views(now)
    # Evicted from buffer; window empty
    assert views["events_in_buffer"] == 0
    assert views["windows"]["1m"]["event_count"] == 0


def test_speed_anomaly_insufficient_events_no_flag():
    engine = SlidingWindowEngine()
    # Write a fake batch baseline
    settings.LOCAL_BATCH_OUT.mkdir(parents=True, exist_ok=True)
    (settings.LOCAL_BATCH_OUT / "latest.json").write_text(
        json.dumps({"summary": {"success_rate": 0.95}}),
        encoding="utf-8",
    )
    now = time.time()
    # Only 2 events — below anomaly threshold of 5
    for _ in range(2):
        engine.add({"event_ts": now, "success": False, "rocket_name": "X"}, now=now)
    views = engine.compute_views(now)
    assert views["anomaly"]["flag"] is False


def test_speed_anomaly_triggers_on_drop():
    engine = SlidingWindowEngine()
    settings.LOCAL_BATCH_OUT.mkdir(parents=True, exist_ok=True)
    (settings.LOCAL_BATCH_OUT / "latest.json").write_text(
        json.dumps({"summary": {"success_rate": 0.95}}),
        encoding="utf-8",
    )
    now = time.time()
    for _ in range(10):
        engine.add({"event_ts": now, "success": False, "rocket_name": "X"}, now=now)
    views = engine.compute_views(now)
    assert views["anomaly"]["flag"] is True
    assert views["anomaly"]["drop"] is not None
    assert views["anomaly"]["drop"] >= settings.ANOMALY_SUCCESS_DROP


def test_speed_add_batch_empty():
    engine = SlidingWindowEngine()
    views = engine.add_batch([])
    assert views["processed_total"] == 0


def test_read_jsonl_missing_file():
    events, offset = read_new_jsonl_lines(Path("/tmp/spacex_no_such_stream.jsonl"), 0)
    assert events == []
    assert offset == 0


def test_read_jsonl_skips_corrupt_lines(tmp_path):
    p = tmp_path / "bad.jsonl"
    p.write_text(
        '{"event_ts": 1, "success": true, "rocket_name": "A"}\n'
        "NOT_JSON\n"
        "\n"
        '{"event_ts": 2, "success": false, "rocket_name": "B"}\n',
        encoding="utf-8",
    )
    events, offset = read_new_jsonl_lines(p, 0)
    assert len(events) == 2
    assert events[0]["rocket_name"] == "A"
    assert events[1]["rocket_name"] == "B"
    assert offset == p.stat().st_size


def test_read_jsonl_offset_resume(tmp_path):
    p = tmp_path / "stream.jsonl"
    line1 = json.dumps({"id": 1}) + "\n"
    line2 = json.dumps({"id": 2}) + "\n"
    p.write_text(line1 + line2, encoding="utf-8")
    events1, off = read_new_jsonl_lines(p, 0)
    assert len(events1) == 2
    # No new data from same offset end
    events2, off2 = read_new_jsonl_lines(p, off)
    assert events2 == []
    assert off2 == off
    # Append and resume
    with p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"id": 3}) + "\n")
    events3, _ = read_new_jsonl_lines(p, off)
    assert len(events3) == 1
    assert events3[0]["id"] == 3


# ---------------------------------------------------------------------------
# Serving merge edges
# ---------------------------------------------------------------------------

def test_merge_both_none():
    merged = merge_views(batch=None, speed=None)
    assert merged["batch"]["available"] is False
    assert merged["speed"]["available"] is False
    assert merged["real_time_questions"]["q1_historical_success_rate"] is None
    assert merged["real_time_questions"]["q2_launches_last_5_minutes"] is None
    assert "Insufficient" in merged["trend"]["interpretation"]


def test_merge_batch_only():
    batch = {
        "summary": {"success_rate": 0.9, "total_launches": 100},
        "by_rocket": {"Falcon 9": {"total": 100, "success": 90, "success_rate": 0.9}},
        "by_year": {},
        "failure_reasons": {},
        "top_rockets_by_volume": [],
        "compute": {"mode": "sequential"},
    }
    merged = merge_views(batch=batch, speed=None)
    assert merged["batch"]["available"] is True
    assert merged["speed"]["available"] is False
    assert merged["real_time_questions"]["q1_historical_success_rate"] == 0.9
    assert "warming up" in merged["trend"]["interpretation"].lower() or "Historical" in merged["trend"]["interpretation"]


def test_merge_speed_only():
    speed = {
        "windows": {
            "1m": {"event_count": 3, "success_rate": 1.0, "top_rockets": []},
            "5m": {"event_count": 10, "success_rate": 0.8, "top_rockets": [{"rocket": "F9", "count": 10}]},
            "15m": {"event_count": 10, "success_rate": 0.8, "top_rockets": []},
        },
        "last_latency_ms": 1.2,
        "processed_total": 10,
        "events_in_buffer": 10,
        "anomaly": {"flag": False},
    }
    merged = merge_views(batch=None, speed=speed)
    assert merged["speed"]["available"] is True
    assert merged["real_time_questions"]["q2_launches_last_5_minutes"] == 10
    assert merged["trend"]["historical_success_rate"] is None


def test_merge_delta_and_interpret_branches():
    assert "Insufficient" in _interpret(None, None, 0)
    assert "warming" in _interpret(0.9, None, 0).lower() or "Historical" in _interpret(0.9, 0.5, 1)
    assert "batch view not yet" in _interpret(None, 0.5, 10).lower()
    assert "ABOVE" in _interpret(0.5, 0.8, 10)
    assert "SIGNIFICANTLY BELOW" in _interpret(0.9, 0.5, 10)
    assert "slightly below" in _interpret(0.9, 0.85, 10).lower()
    assert "aligned" in _interpret(0.9, 0.91, 10).lower()


def test_merge_partial_windows():
    # Speed view missing some window keys
    speed = {
        "windows": {"5m": {"event_count": 4, "success_rate": 0.5, "top_rockets": []}},
        "processed_total": 4,
    }
    batch = {"summary": {"success_rate": 0.9, "total_launches": 50}}
    merged = merge_views(batch=batch, speed=speed)
    assert merged["real_time_questions"]["q2_launches_last_5_minutes"] == 4
    assert merged["trend"]["recent_1m_event_count"] is None


# ---------------------------------------------------------------------------
# Sample data / API fallback edges
# ---------------------------------------------------------------------------

def test_fetch_force_sample_always_works():
    data = fetch_launches(force_sample=True)
    assert isinstance(data, list)
    assert len(data) > 0


def test_persist_speed_local_roundtrip():
    engine = SlidingWindowEngine()
    now = time.time()
    engine.add({"event_ts": now, "success": True, "rocket_name": "F9"}, now=now)
    views = engine.compute_views(now)
    path = persist_speed_views(views, mode="local")
    assert Path(path).exists()
    loaded = json.loads(Path(path).read_text(encoding="utf-8"))
    assert loaded["windows"]["1m"]["event_count"] == 1


def test_load_events_from_raw_falls_back_to_sample(tmp_path, monkeypatch):
    # Point stream at empty/missing and ensure sample path works
    monkeypatch.setattr(settings, "LOCAL_STREAM_FILE", tmp_path / "empty.jsonl")
    events = load_events_from_raw()
    assert len(events) > 0
    assert "rocket_name" in events[0]
