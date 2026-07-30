# Serving merge: batch (full history) + speed (recent windows)

from __future__ import annotations

import json
import time
from decimal import Decimal
from typing import Any

from config import settings


def _to_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return float(val)
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, str):
        try:
            return float(val)
        except ValueError:
            return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _to_int(val: Any) -> int | None:
    # Missing / unparsable values stay None so merge can distinguish "unknown" from zero.
    f = _to_float(val)
    if f is None:
        return None
    return int(f)


def _load_json_path(path) -> dict[str, Any] | None:
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None
    return None


def _load_batch_from_s3() -> dict[str, Any] | None:
    try:
        from common.aws_clients import s3

        obj = s3().get_object(
            Bucket=settings.S3_BUCKET, Key=f"{settings.S3_BATCH_PREFIX}latest.json"
        )
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None


def _load_speed_from_s3() -> dict[str, Any] | None:
    try:
        from common.aws_clients import s3

        obj = s3().get_object(
            Bucket=settings.S3_BUCKET, Key=f"{settings.S3_SPEED_PREFIX}latest.json"
        )
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None


def _load_speed_from_dynamodb() -> dict[str, Any] | None:
    try:
        from common.aws_clients import dynamodb_resource

        table = dynamodb_resource().Table(settings.DYNAMODB_SPEED_TABLE)
        resp = table.get_item(Key={"pk": "SPEED_VIEW", "sk": "LATEST"})
        item = resp.get("Item")
        if item and "payload" in item:
            # Decimal-safe round-trip then coerce numbers
            raw = json.loads(json.dumps(item["payload"], default=str))
            return raw
    except Exception:  # noqa: BLE001
        return None
    return None


def _speed_event_count(view: dict[str, Any] | None) -> int:
    if not view:
        return 0
    windows = view.get("windows") or {}
    best = 0
    for w in windows.values():
        if isinstance(w, dict):
            best = max(best, _to_int(w.get("event_count")) or 0)
    best = max(best, _to_int(view.get("processed_total")) or 0)
    best = max(best, _to_int(view.get("events_in_buffer")) or 0)
    return best


def load_batch_views() -> dict[str, Any] | None:
    # AWS mode: prefer S3 (source of truth) over stale local cache
    if not settings.is_local():
        remote = _load_batch_from_s3()
        if remote:
            return remote
    return _load_json_path(settings.LOCAL_BATCH_OUT / "latest.json")


def load_speed_views() -> dict[str, Any] | None:
    # AWS mode: pick the richest view among DynamoDB, S3, and local
    if not settings.is_local():
        candidates = [
            _load_speed_from_dynamodb(),
            _load_speed_from_s3(),
            _load_json_path(settings.LOCAL_SPEED_OUT / "latest.json"),
        ]
        candidates = [c for c in candidates if c]
        if not candidates:
            return None
        return max(candidates, key=_speed_event_count)
    return _load_json_path(settings.LOCAL_SPEED_OUT / "latest.json")


# Sentinel: omit args to load from disk; pass None for explicit empty side
_LOAD = object()


def merge_views(
    batch: Any = _LOAD,
    speed: Any = _LOAD,
) -> dict[str, Any]:
    if batch is _LOAD:
        batch = load_batch_views()
    if speed is _LOAD:
        speed = load_speed_views()

    hist_rate = None
    hist_total = None
    if batch:
        hist_rate = _to_float((batch.get("summary") or {}).get("success_rate"))
        hist_total = _to_int((batch.get("summary") or {}).get("total_launches"))

    windows = (speed or {}).get("windows") or {}
    w5 = windows.get("5m") or {}
    w1 = windows.get("1m") or {}
    w15 = windows.get("15m") or {}
    recent_rate = _to_float(w5.get("success_rate"))
    n5 = _to_int(w5.get("event_count"))
    n1 = _to_int(w1.get("event_count"))
    n15 = _to_int(w15.get("event_count"))

    if recent_rate is not None and hist_rate is not None:
        delta = round(recent_rate - hist_rate, 4)
    else:
        delta = None

    trend = {
        "historical_success_rate": hist_rate,
        "recent_5m_success_rate": recent_rate,
        "recent_1m_event_count": n1,
        "recent_5m_event_count": n5,
        "recent_15m_event_count": n15,
        "delta_success_rate": delta,
        "interpretation": _interpret(hist_rate, recent_rate, n5),
    }

    merged = {
        "layer": "serving",
        "architecture": "lambda",
        "merged_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "real_time_questions": {
            "q1_historical_success_rate": hist_rate,
            "q1_total_launches": hist_total,
            "q2_launches_last_5_minutes": n5,
            "q2_success_rate_last_5_minutes": recent_rate,
            "q2_top_rockets_last_5_minutes": w5.get("top_rockets"),
            "q3_operational_trend": trend,
        },
        "batch": {
            "available": batch is not None,
            "summary": (batch or {}).get("summary"),
            "by_rocket": (batch or {}).get("by_rocket"),
            "by_year": (batch or {}).get("by_year"),
            "failure_reasons": (batch or {}).get("failure_reasons"),
            "top_rockets_by_volume": (batch or {}).get("top_rockets_by_volume"),
            "compute": (batch or {}).get("compute"),
        },
        "speed": {
            "available": speed is not None,
            "windows": windows,
            "anomaly": (speed or {}).get("anomaly"),
            "last_latency_ms": _to_float((speed or {}).get("last_latency_ms")),
            "processed_total": _to_int((speed or {}).get("processed_total")),
            "events_in_buffer": _to_int((speed or {}).get("events_in_buffer")),
        },
        "trend": trend,
    }

    out = settings.LOCAL_SERVING_OUT / "latest.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(merged, indent=2, default=str), encoding="utf-8")
    return merged


def _interpret(hist: float | None, recent: float | None, n: Any) -> str:
    hist = _to_float(hist)
    recent = _to_float(recent)
    n_i = _to_int(n)
    if n_i is None:
        n_i = 0
    if hist is None and recent is None:
        return "Insufficient data from batch and speed layers."
    if recent is None or n_i < 3:
        return "Historical view available; recent window still warming up."
    if hist is None:
        return "Recent window active; batch view not yet computed."
    delta = recent - hist
    if delta >= 0.05:
        return "Recent success rate is ABOVE historical baseline (positive operational trend)."
    if delta <= -settings.ANOMALY_SUCCESS_DROP:
        return "Recent success rate is SIGNIFICANTLY BELOW historical baseline (investigate)."
    if delta < 0:
        return "Recent success rate is slightly below historical baseline."
    return "Recent success rate is aligned with historical baseline."
