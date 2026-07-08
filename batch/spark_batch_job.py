#!/usr/bin/env python3
# Batch layer — full-history SpaceX launch analytics.
# Pure-Python MapReduce (always available) + optional PySpark.

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.logging_util import setup_logging
from common.spacex_client import fetch_launches, normalize_launch_event
from config import settings

logger = setup_logging(name="batch")


def map_launch(event: dict) -> list[tuple[str, Any]]:
    # Emit intermediate key-value pairs for one launch event
    out: list[tuple[str, Any]] = []
    rocket = event.get("rocket_name") or "Unknown"
    success = event.get("success")
    year = "unknown"
    date_utc = event.get("date_utc") or ""
    if len(date_utc) >= 4 and date_utc[:4].isdigit():
        year = date_utc[:4]
    region = event.get("launchpad_region") or "Unknown"
    pad = event.get("launchpad_name") or "Unknown"

    out.append(("total", 1))
    if success is True:
        out.append(("success", 1))
        out.append((f"rocket_success|{rocket}", 1))
        out.append((f"year_success|{year}", 1))
        out.append((f"region_success|{region}", 1))
        out.append((f"pad_success|{pad}", 1))
    elif success is False:
        out.append(("failure", 1))
        out.append((f"rocket_failure|{rocket}", 1))
        out.append((f"year_failure|{year}", 1))
        out.append((f"region_failure|{region}", 1))
        out.append((f"pad_failure|{pad}", 1))
        reason = event.get("failure_reason") or "unspecified"
        out.append((f"failure_reason|{reason}", 1))
    else:
        out.append(("unknown_outcome", 1))

    out.append((f"rocket_total|{rocket}", 1))
    out.append((f"year_total|{year}", 1))
    out.append((f"region_total|{region}", 1))
    out.append((f"pad_total|{pad}", 1))

    if event.get("core_reused"):
        out.append(("core_reused", 1))
        out.append((f"rocket_reused|{rocket}", 1))
    if event.get("landing_attempt"):
        out.append(("landing_attempt", 1))
        if event.get("landing_success"):
            out.append(("landing_success", 1))
    if event.get("crew_count", 0) > 0:
        out.append(("crewed_missions", 1))
    return out


def _map_chunk(chunk: list[dict]) -> list[tuple[str, int]]:
    pairs: list[tuple[str, int]] = []
    for ev in chunk:
        for k, v in map_launch(ev):
            pairs.append((k, int(v)))
    return pairs


def reduce_pairs(pairs: Iterable[tuple[str, int]]) -> dict[str, int]:
    acc: dict[str, int] = defaultdict(int)
    for k, v in pairs:
        acc[k] += v
    return dict(acc)


def build_views(counts: dict[str, int]) -> dict[str, Any]:
    # Turn flat MapReduce counts into structured batch views

    def rate(succ: int, total: int) -> float | None:
        if total <= 0:
            return None
        return round(succ / total, 4)

    total = counts.get("total", 0)
    success = counts.get("success", 0)
    failure = counts.get("failure", 0)

    by_rocket: dict[str, dict] = {}
    by_year: dict[str, dict] = {}
    by_region: dict[str, dict] = {}
    by_pad: dict[str, dict] = {}
    failure_reasons: dict[str, int] = {}

    for key, val in counts.items():
        if key.startswith("rocket_total|"):
            name = key.split("|", 1)[1]
            by_rocket.setdefault(
                name, {"total": 0, "success": 0, "failure": 0, "reused_cores": 0}
            )
            by_rocket[name]["total"] = val
        elif key.startswith("rocket_success|"):
            name = key.split("|", 1)[1]
            by_rocket.setdefault(
                name, {"total": 0, "success": 0, "failure": 0, "reused_cores": 0}
            )
            by_rocket[name]["success"] = val
        elif key.startswith("rocket_failure|"):
            name = key.split("|", 1)[1]
            by_rocket.setdefault(
                name, {"total": 0, "success": 0, "failure": 0, "reused_cores": 0}
            )
            by_rocket[name]["failure"] = val
        elif key.startswith("rocket_reused|"):
            name = key.split("|", 1)[1]
            by_rocket.setdefault(
                name, {"total": 0, "success": 0, "failure": 0, "reused_cores": 0}
            )
            by_rocket[name]["reused_cores"] = val
        elif key.startswith("year_total|"):
            y = key.split("|", 1)[1]
            by_year.setdefault(y, {"total": 0, "success": 0, "failure": 0})
            by_year[y]["total"] = val
        elif key.startswith("year_success|"):
            y = key.split("|", 1)[1]
            by_year.setdefault(y, {"total": 0, "success": 0, "failure": 0})
            by_year[y]["success"] = val
        elif key.startswith("year_failure|"):
            y = key.split("|", 1)[1]
            by_year.setdefault(y, {"total": 0, "success": 0, "failure": 0})
            by_year[y]["failure"] = val
        elif key.startswith("region_total|"):
            r = key.split("|", 1)[1]
            by_region.setdefault(r, {"total": 0, "success": 0, "failure": 0})
            by_region[r]["total"] = val
        elif key.startswith("region_success|"):
            r = key.split("|", 1)[1]
            by_region.setdefault(r, {"total": 0, "success": 0, "failure": 0})
            by_region[r]["success"] = val
        elif key.startswith("region_failure|"):
            r = key.split("|", 1)[1]
            by_region.setdefault(r, {"total": 0, "success": 0, "failure": 0})
            by_region[r]["failure"] = val
        elif key.startswith("pad_total|"):
            p = key.split("|", 1)[1]
            by_pad.setdefault(p, {"total": 0, "success": 0, "failure": 0})
            by_pad[p]["total"] = val
        elif key.startswith("pad_success|"):
            p = key.split("|", 1)[1]
            by_pad.setdefault(p, {"total": 0, "success": 0, "failure": 0})
            by_pad[p]["success"] = val
        elif key.startswith("pad_failure|"):
            p = key.split("|", 1)[1]
            by_pad.setdefault(p, {"total": 0, "success": 0, "failure": 0})
            by_pad[p]["failure"] = val
        elif key.startswith("failure_reason|"):
            failure_reasons[key.split("|", 1)[1]] = val

    for d in (by_rocket, by_year, by_region, by_pad):
        for meta in d.values():
            meta["success_rate"] = rate(meta.get("success", 0), meta.get("total", 0))

    top_rockets = sorted(
        [{"rocket": k, **v} for k, v in by_rocket.items()],
        key=lambda x: x["total"],
        reverse=True,
    )

    return {
        "layer": "batch",
        "view_type": "full_history",
        "summary": {
            "total_launches": total,
            "successes": success,
            "failures": failure,
            "unknown_outcome": counts.get("unknown_outcome", 0),
            "success_rate": rate(success, total),
            "core_reused_count": counts.get("core_reused", 0),
            "landing_attempts": counts.get("landing_attempt", 0),
            "landing_successes": counts.get("landing_success", 0),
            "landing_success_rate": rate(
                counts.get("landing_success", 0), counts.get("landing_attempt", 0)
            ),
            "crewed_missions": counts.get("crewed_missions", 0),
        },
        "by_rocket": by_rocket,
        "by_year": dict(sorted(by_year.items())),
        "by_region": by_region,
        "by_launchpad": by_pad,
        "failure_reasons": dict(
            sorted(failure_reasons.items(), key=lambda kv: kv[1], reverse=True)
        ),
        "top_rockets_by_volume": top_rockets,
    }


def run_mapreduce_sequential(events: list[dict]) -> tuple[dict[str, Any], float]:
    t0 = time.perf_counter()
    pairs: list[tuple[str, int]] = []
    for ev in events:
        for k, v in map_launch(ev):
            pairs.append((k, int(v)))
    counts = reduce_pairs(pairs)
    views = build_views(counts)
    elapsed = time.perf_counter() - t0
    views["compute"] = {
        "mode": "sequential",
        "seconds": round(elapsed, 4),
        "records": len(events),
    }
    return views, elapsed


def run_mapreduce_parallel(
    events: list[dict], workers: int | None = None
) -> tuple[dict[str, Any], float]:
    # Partition events across a process pool (map), then reduce
    workers = workers or settings.BATCH_PARTITIONS
    workers = max(1, min(workers, len(events) or 1))
    chunk_size = max(1, (len(events) + workers - 1) // workers)
    chunks = [events[i : i + chunk_size] for i in range(0, len(events), chunk_size)]

    t0 = time.perf_counter()
    all_pairs: list[tuple[str, int]] = []
    if workers == 1 or len(chunks) == 1:
        all_pairs = _map_chunk(events)
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_map_chunk, c) for c in chunks]
            for fut in as_completed(futures):
                all_pairs.extend(fut.result())
    counts = reduce_pairs(all_pairs)
    views = build_views(counts)
    elapsed = time.perf_counter() - t0
    views["compute"] = {
        "mode": "parallel",
        "workers": workers,
        "chunks": len(chunks),
        "seconds": round(elapsed, 4),
        "records": len(events),
    }
    return views, elapsed


def run_pyspark_batch(
    events: list[dict], partitions: int | None = None
) -> tuple[dict[str, Any], float]:
    partitions = partitions or settings.BATCH_PARTITIONS
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise RuntimeError(
            "PySpark not installed. Use --engine python or: pip install pyspark"
        ) from exc

    t0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName(settings.SPARK_APP_NAME)
        .master(settings.SPARK_MASTER)
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        rdd = spark.sparkContext.parallelize(events, partitions)
        counts_rdd = rdd.flatMap(map_launch).reduceByKey(lambda a, b: int(a) + int(b))
        counts = {k: int(v) for k, v in counts_rdd.collect()}
        views = build_views(counts)

        df = spark.createDataFrame(
            [
                {
                    "rocket_name": e.get("rocket_name"),
                    "success": e.get("success"),
                    "year": (e.get("date_utc") or "????")[:4],
                }
                for e in events
            ]
        )
        rocket_df = (
            df.groupBy("rocket_name")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(F.col("success") == True, 1).otherwise(0)).alias(  # noqa: E712
                    "successes"
                ),
            )
            .collect()
        )
        views["spark_df_check"] = {
            row["rocket_name"]: {"total": row["total"], "successes": row["successes"]}
            for row in rocket_df
        }
    finally:
        spark.stop()

    elapsed = time.perf_counter() - t0
    views["compute"] = {
        "mode": "pyspark",
        "partitions": partitions,
        "seconds": round(elapsed, 4),
        "records": len(events),
    }
    return views, elapsed


def load_events_from_raw() -> list[dict]:
    # Prefer accumulated raw stream; else full history from API/sample
    stream = settings.LOCAL_STREAM_FILE
    events: list[dict] = []
    if stream.exists() and stream.stat().st_size > 0:
        with stream.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        if events:
            logger.info("Loaded %d events from local stream for batch", len(events))
            return events

    launches = fetch_launches(force_sample=True)
    events = [normalize_launch_event(L) for L in launches]
    logger.info("Loaded %d launches from sample/API for batch", len(events))
    return events


def persist_views(views: dict[str, Any], mode: str | None = None) -> Path | str:
    mode = (mode or settings.MODE).lower()
    ts = time.strftime("%Y%m%dT%H%M%S")
    views["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    payload = json.dumps(views, indent=2, default=str)

    out_path = settings.LOCAL_BATCH_OUT / "latest.json"
    out_path.write_text(payload, encoding="utf-8")
    hist = settings.LOCAL_BATCH_OUT / f"batch_{ts}.json"
    hist.write_text(payload, encoding="utf-8")
    logger.info("Wrote batch views → %s", out_path)

    if mode == "aws":
        from common.aws_clients import s3_put_json

        key = f"{settings.S3_BATCH_PREFIX}latest.json"
        s3_put_json(settings.S3_BUCKET, key, views)
        s3_put_json(
            settings.S3_BUCKET, f"{settings.S3_BATCH_PREFIX}batch_{ts}.json", views
        )
        logger.info("Uploaded batch views → s3://%s/%s", settings.S3_BUCKET, key)
        return f"s3://{settings.S3_BUCKET}/{key}"
    return out_path


def run_batch(
    engine: str = "python",
    workers: int | None = None,
    sequential: bool = False,
    mode: str | None = None,
    events: list[dict] | None = None,
) -> dict[str, Any]:
    events = events if events is not None else load_events_from_raw()
    if not events:
        raise RuntimeError("No events for batch job")

    if engine == "pyspark":
        views, elapsed = run_pyspark_batch(events, partitions=workers)
    elif sequential:
        views, elapsed = run_mapreduce_sequential(events)
    else:
        views, elapsed = run_mapreduce_parallel(events, workers=workers)

    path = persist_views(views, mode=mode)
    logger.info("Batch complete in %.4fs → %s", elapsed, path)
    return views


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="SpaceX batch layer (MapReduce / Spark)")
    p.add_argument("--engine", choices=["python", "pyspark"], default="python")
    p.add_argument("--workers", type=int, default=None, help="Parallel workers / partitions")
    p.add_argument("--sequential", action="store_true")
    p.add_argument("--mode", choices=["local", "aws"], default=None)
    args = p.parse_args(argv)
    run_batch(
        engine=args.engine,
        workers=args.workers,
        sequential=args.sequential,
        mode=args.mode,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
