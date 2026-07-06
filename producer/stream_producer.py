#!/usr/bin/env python3
# Continuous stream producer for SpaceX launch events.
# Replays history at a controlled rate into local JSONL or Kinesis.

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.logging_util import setup_logging
from common.spacex_client import fetch_launches, normalize_launch_event
from config import settings

logger = setup_logging(name="producer")


class LocalSink:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = path.open("a", encoding="utf-8")
        self.count = 0

    def put(self, event: dict) -> None:
        self._fh.write(json.dumps(event, default=str) + "\n")
        self._fh.flush()
        self.count += 1

    def close(self) -> None:
        self._fh.close()


class KinesisSink:
    def __init__(self, stream_name: str):
        from common.aws_clients import kinesis

        self.client = kinesis()
        self.stream_name = stream_name
        self.count = 0

    def put(self, event: dict) -> None:
        payload = json.dumps(event, default=str).encode("utf-8")
        pk = str(event.get("rocket_name") or event.get("id") or uuid.uuid4())
        self.client.put_record(
            StreamName=self.stream_name,
            Data=payload,
            PartitionKey=pk,
        )
        self.count += 1

    def close(self) -> None:
        pass


def build_sink(mode: str):
    if mode == "aws":
        logger.info(
            "Kinesis sink → stream=%s region=%s",
            settings.KINESIS_STREAM_NAME,
            settings.AWS_REGION,
        )
        return KinesisSink(settings.KINESIS_STREAM_NAME)
    # Rotate oversized local stream files
    if (
        settings.LOCAL_STREAM_FILE.exists()
        and settings.LOCAL_STREAM_FILE.stat().st_size > 50_000_000
    ):
        settings.LOCAL_STREAM_FILE.unlink()
    logger.info("Local sink → %s", settings.LOCAL_STREAM_FILE)
    return LocalSink(settings.LOCAL_STREAM_FILE)


def run_producer(
    rate: float | None = None,
    loop: bool | None = None,
    max_events: int | None = None,
    mode: str | None = None,
    force_sample: bool = False,
) -> int:
    rate = rate if rate is not None else settings.PRODUCER_RATE_EPS
    loop = settings.PRODUCER_LOOP if loop is None else loop
    max_events = settings.PRODUCER_MAX_EVENTS if max_events is None else max_events
    mode = (mode or settings.MODE).lower()

    launches = fetch_launches(force_sample=force_sample)
    if not launches:
        raise RuntimeError("No launches available to stream")

    launches = sorted(launches, key=lambda x: x.get("date_unix") or 0)
    sink = build_sink(mode)
    interval = 1.0 / rate if rate > 0 else 0.0
    emitted = 0
    start = time.time()

    logger.info(
        "Starting producer: %d source launches | rate=%.2f eps | loop=%s | max=%s | mode=%s",
        len(launches),
        rate,
        loop,
        max_events or "∞",
        mode,
    )

    try:
        while True:
            for launch in launches:
                event = normalize_launch_event(launch, event_ts=time.time())
                event["producer_seq"] = emitted + 1
                event["ingest_id"] = str(uuid.uuid4())
                sink.put(event)
                emitted += 1

                if emitted % 50 == 0:
                    elapsed = max(time.time() - start, 1e-6)
                    logger.info(
                        "Emitted %d events (%.1f eps effective)",
                        emitted,
                        emitted / elapsed,
                    )

                if max_events and emitted >= max_events:
                    logger.info("Reached max_events=%d", max_events)
                    return emitted

                if interval > 0:
                    time.sleep(interval)

            if not loop:
                break
            logger.info("Completed one full history pass (%d events); looping…", emitted)
    except KeyboardInterrupt:
        logger.info("Producer interrupted by user after %d events", emitted)
    finally:
        sink.close()
        elapsed = max(time.time() - start, 1e-6)
        logger.info(
            "Producer stopped. total=%d duration=%.2fs throughput=%.2f eps",
            emitted,
            elapsed,
            emitted / elapsed,
        )
    return emitted


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="SpaceX launch stream producer")
    p.add_argument("--mode", choices=["local", "aws"], default=None)
    p.add_argument("--rate", type=float, default=None, help="Events per second")
    p.add_argument("--max-events", type=int, default=None)
    p.add_argument("--no-loop", action="store_true")
    p.add_argument("--force-sample", action="store_true", help="Skip live API")
    p.add_argument("--truncate-local", action="store_true", help="Clear local stream first")
    args = p.parse_args(argv)

    if args.truncate_local and settings.LOCAL_STREAM_FILE.exists():
        settings.LOCAL_STREAM_FILE.unlink()
        logger.info("Truncated %s", settings.LOCAL_STREAM_FILE)

    run_producer(
        rate=args.rate,
        loop=False if args.no_loop else None,
        max_events=args.max_events,
        mode=args.mode,
        force_sample=args.force_sample,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
