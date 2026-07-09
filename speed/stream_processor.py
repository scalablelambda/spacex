#!/usr/bin/env python3
# Speed layer — sliding-window stream processor.
# Windows: 1m, 5m, 15m (see settings.SPEED_WINDOWS_SEC).

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.logging_util import setup_logging
from config import settings

logger = setup_logging(name="speed")


class SlidingWindowEngine:
    # In-memory multi-window buffer over (event_ts, event)

    def __init__(self, windows_sec: dict[str, int] | None = None):
        self.windows_sec = windows_sec or dict(settings.SPEED_WINDOWS_SEC)
        max_win = max(self.windows_sec.values()) if self.windows_sec else 900
        self._events: deque[tuple[float, dict]] = deque()
        self._max_span = max_win + 60
        self.processed = 0
        self.last_latency_ms: float | None = None

    def _evict(self, now: float) -> None:
        cutoff = now - self._max_span
        while self._events and self._events[0][0] < cutoff:
            self._events.popleft()

    def add(self, event: dict, now: float | None = None) -> dict[str, Any]:
        now = now if now is not None else time.time()
        event_ts = float(event.get("event_ts") or now)
        self.last_latency_ms = max(0.0, (now - event_ts) * 1000.0)
        self._events.append((event_ts, event))
        self.processed += 1
        self._evict(now)
        return self.compute_views(now)

    def add_batch(self, events: list[dict], now: float | None = None) -> dict[str, Any]:
        now = now if now is not None else time.time()
        for ev in events:
            self.add(ev, now=now)
        return self.compute_views(now)

    def _window_events(self, now: float, span: int) -> list[dict]:
        cutoff = now - span
        return [ev for ts, ev in self._events if ts >= cutoff]

    def _aggregate(self, events: list[dict]) -> dict[str, Any]:
        total = len(events)
        succ = sum(1 for e in events if e.get("success") is True)
        fail = sum(1 for e in events if e.get("success") is False)
        rocket_counts = Counter(e.get("rocket_name") or "Unknown" for e in events)
        top = [{"rocket": r, "count": c} for r, c in rocket_counts.most_common(5)]
        return {
            "event_count": total,
            "success_count": succ,
            "failure_count": fail,
            "unknown_count": total - succ - fail,
            "success_rate": round(succ / total, 4) if total else None,
            "top_rockets": top,
            "by_rocket": dict(rocket_counts),
        }

    def compute_views(self, now: float | None = None) -> dict[str, Any]:
        now = now if now is not None else time.time()
        self._evict(now)
        windows: dict[str, Any] = {}
        for name, span in self.windows_sec.items():
            windows[name] = {
                "window_sec": span,
                **self._aggregate(self._window_events(now, span)),
            }

        anomaly = self._detect_anomaly(windows)
        return {
            "layer": "speed",
            "view_type": "sliding_windows",
            "computed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
            "computed_ts": now,
            "events_in_buffer": len(self._events),
            "processed_total": self.processed,
            "last_latency_ms": round(self.last_latency_ms, 3)
            if self.last_latency_ms is not None
            else None,
            "windows": windows,
            "anomaly": anomaly,
        }

    def _detect_anomaly(self, windows: dict) -> dict[str, Any]:
        hist_rate = _load_batch_success_rate()
        w5 = windows.get("5m") or {}
        recent = w5.get("success_rate")
        flag = False
        drop = None
        if hist_rate is not None and recent is not None and w5.get("event_count", 0) >= 5:
            drop = round(hist_rate - recent, 4)
            flag = drop >= settings.ANOMALY_SUCCESS_DROP
        return {
            "flag": flag,
            "historical_success_rate": hist_rate,
            "window_5m_success_rate": recent,
            "drop": drop,
            "threshold": settings.ANOMALY_SUCCESS_DROP,
            "message": (
                "Recent 5-minute success rate significantly below historical baseline"
                if flag
                else "No anomaly"
            ),
        }


def _load_batch_success_rate() -> float | None:
    path = settings.LOCAL_BATCH_OUT / "latest.json"
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data.get("summary", {}).get("success_rate")
    except Exception:  # noqa: BLE001
        return None


def persist_speed_views(views: dict[str, Any], mode: str | None = None) -> Path | str:
    mode = (mode or settings.MODE).lower()
    payload = json.dumps(views, indent=2, default=str)
    out = settings.LOCAL_SPEED_OUT / "latest.json"
    out.write_text(payload, encoding="utf-8")

    if mode == "aws":
        try:
            from decimal import Decimal

            from common.aws_clients import dynamodb_resource, s3_put_json

            s3_put_json(
                settings.S3_BUCKET,
                f"{settings.S3_SPEED_PREFIX}latest.json",
                views,
            )
            table = dynamodb_resource().Table(settings.DYNAMODB_SPEED_TABLE)
            item = {
                "pk": "SPEED_VIEW",
                "sk": "LATEST",
                "payload": json.loads(json.dumps(views, default=str), parse_float=Decimal),
                "updated_at": views.get("computed_at"),
            }
            table.put_item(Item=item)
            return f"dynamodb://{settings.DYNAMODB_SPEED_TABLE}/SPEED_VIEW"
        except Exception as exc:  # noqa: BLE001
            logger.warning("AWS speed persist failed (%s); local only", exc)
    return out


def read_new_jsonl_lines(path: Path, offset: int) -> tuple[list[dict], int]:
    if not path.exists():
        return [], offset
    events: list[dict] = []
    with path.open("r", encoding="utf-8") as fh:
        fh.seek(offset)
        while True:
            line = fh.readline()
            if not line:
                break
            offset = fh.tell()
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events, offset


def run_local_tail(
    duration_sec: float | None = None,
    microbatch: float | None = None,
    once: bool = False,
) -> dict[str, Any]:
    microbatch = microbatch if microbatch is not None else settings.SPEED_MICROBATCH_SEC
    engine = SlidingWindowEngine()
    offset = 0
    path = settings.LOCAL_STREAM_FILE
    start = time.time()
    views: dict[str, Any] = engine.compute_views()

    logger.info(
        "Speed layer tailing %s | windows=%s | microbatch=%.1fs",
        path,
        list(settings.SPEED_WINDOWS_SEC.keys()),
        microbatch,
    )

    while True:
        events, offset = read_new_jsonl_lines(path, offset)
        if events:
            t0 = time.perf_counter()
            views = engine.add_batch(events)
            proc_ms = (time.perf_counter() - t0) * 1000
            views["microbatch"] = {
                "events": len(events),
                "process_ms": round(proc_ms, 3),
            }
            persist_speed_views(views, mode="local")
            logger.info(
                "Speed update: +%d events | buffer=%d | 5m_count=%s | latency_ms=%s",
                len(events),
                views.get("events_in_buffer"),
                views["windows"].get("5m", {}).get("event_count"),
                views.get("last_latency_ms"),
            )
        elif once:
            if engine.processed == 0 and path.exists():
                events, offset = read_new_jsonl_lines(path, 0)
                if events:
                    views = engine.add_batch(events)
            views = engine.compute_views()
            persist_speed_views(views, mode="local")
            break

        if duration_sec is not None and (time.time() - start) >= duration_sec:
            views = engine.compute_views()
            persist_speed_views(views, mode="local")
            break

        if once:
            break
        time.sleep(microbatch)

    return views


def process_kinesis_records(records: list[dict]) -> dict[str, Any]:
    engine = SlidingWindowEngine()
    events = []
    for rec in records:
        if isinstance(rec, (bytes, bytearray)):
            rec = json.loads(rec.decode("utf-8"))
        elif isinstance(rec, str):
            rec = json.loads(rec)
        events.append(rec)
    views = engine.add_batch(events)
    persist_speed_views(views, mode=settings.MODE)
    return views


def run_kinesis_consumer(duration_sec: float | None = None) -> dict[str, Any]:
    from common.aws_clients import kinesis

    client = kinesis()
    stream = settings.KINESIS_STREAM_NAME
    desc = client.describe_stream(StreamName=stream)
    shards = desc["StreamDescription"]["Shards"]
    iterators = {}
    for sh in shards:
        sid = sh["ShardId"]
        it = client.get_shard_iterator(
            StreamName=stream, ShardId=sid, ShardIteratorType="LATEST"
        )["ShardIterator"]
        iterators[sid] = it

    engine = SlidingWindowEngine()
    start = time.time()
    views = engine.compute_views()
    logger.info("Kinesis consumer on %s shards=%d", stream, len(shards))

    while True:
        batch: list[dict] = []
        for sid, it in list(iterators.items()):
            if not it:
                continue
            resp = client.get_records(ShardIterator=it, Limit=100)
            iterators[sid] = resp.get("NextShardIterator")
            for r in resp.get("Records", []):
                try:
                    batch.append(json.loads(r["Data"]))
                except Exception:  # noqa: BLE001
                    continue
        if batch:
            views = engine.add_batch(batch)
            persist_speed_views(views, mode="aws")
            logger.info(
                "Kinesis speed +%d | buffer=%d", len(batch), views["events_in_buffer"]
            )

        if duration_sec is not None and (time.time() - start) >= duration_sec:
            break
        time.sleep(settings.SPEED_MICROBATCH_SEC)
    return views


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="SpaceX speed layer (sliding windows)")
    p.add_argument("--mode", choices=["local", "aws"], default=None)
    p.add_argument("--duration", type=float, default=None)
    p.add_argument("--once", action="store_true")
    p.add_argument("--microbatch", type=float, default=None)
    args = p.parse_args(argv)
    mode = (args.mode or settings.MODE).lower()

    if mode == "aws":
        run_kinesis_consumer(duration_sec=args.duration)
    else:
        run_local_tail(
            duration_sec=args.duration,
            microbatch=args.microbatch,
            once=args.once,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
