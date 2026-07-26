#!/usr/bin/env python3
# Benchmarks: batch sequential vs parallel, speed latency, producer throughput

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from batch.spark_batch_job import (
    run_mapreduce_parallel,
    run_mapreduce_sequential,
)
from common.logging_util import setup_logging
from common.spacex_client import fetch_launches, normalize_launch_event
from config import settings
from speed.stream_processor import SlidingWindowEngine

logger = setup_logging(name="benchmarks")


def _load_events(n: int | None = None) -> list[dict]:
    launches = fetch_launches(force_sample=True)
    events = [normalize_launch_event(L) for L in launches]
    # Amplify dataset for more meaningful parallel timing
    if n and n > len(events):
        reps = (n + len(events) - 1) // len(events)
        events = (events * reps)[:n]
    elif n:
        events = events[:n]
    return events


def bench_batch(events: list[dict], worker_list: list[int]) -> dict:
    results = {"sequential": None, "parallel": []}
    views_s, t_s = run_mapreduce_sequential(events)
    results["sequential"] = {
        "seconds": round(t_s, 6),
        "records": len(events),
        "success_rate": views_s["summary"]["success_rate"],
    }
    base = t_s if t_s > 0 else 1e-9
    for w in worker_list:
        views_p, t_p = run_mapreduce_parallel(events, workers=w)
        results["parallel"].append(
            {
                "workers": w,
                "seconds": round(t_p, 6),
                "speedup": round(base / t_p, 4) if t_p > 0 else None,
                "records": len(events),
                "success_rate": views_p["summary"]["success_rate"],
            }
        )
    return results


def bench_speed_latency(events: list[dict], rates: list[float]) -> dict:
    # Simulate ingest at different rates; measure processing latency per micro-batch
    out = []
    for rate in rates:
        engine = SlidingWindowEngine()
        interval = 1.0 / rate if rate > 0 else 0.0
        latencies = []
        batch_ms = []
        t0 = time.perf_counter()
        now = time.time()
        for i, ev in enumerate(events):
            ev = dict(ev)
            ev["event_ts"] = now + i * interval
            t_b = time.perf_counter()
            views = engine.add(ev, now=ev["event_ts"] + 0.001)
            batch_ms.append((time.perf_counter() - t_b) * 1000)
            if views.get("last_latency_ms") is not None:
                latencies.append(views["last_latency_ms"])
        wall = time.perf_counter() - t0
        out.append(
            {
                "target_rate_eps": rate,
                "events": len(events),
                "wall_seconds": round(wall, 4),
                "achieved_eps": round(len(events) / wall, 2) if wall > 0 else None,
                "avg_event_latency_ms": round(sum(latencies) / len(latencies), 4)
                if latencies
                else None,
                "p95_process_ms": round(sorted(batch_ms)[int(0.95 * (len(batch_ms) - 1))], 4)
                if batch_ms
                else None,
                "final_5m_count": views["windows"]["5m"]["event_count"],
            }
        )
    return {"speed_latency": out}


def bench_throughput_over_time(events: list[dict], chunk: int = 50) -> dict:
    engine = SlidingWindowEngine()
    series = []
    t0 = time.perf_counter()
    processed = 0
    now = time.time()
    for i in range(0, len(events), chunk):
        batch = events[i : i + chunk]
        for j, ev in enumerate(batch):
            e = dict(ev)
            e["event_ts"] = now + processed + j
            engine.add(e, now=e["event_ts"] + 0.0005)
        processed += len(batch)
        elapsed = time.perf_counter() - t0
        series.append(
            {
                "t": round(elapsed, 4),
                "processed": processed,
                "eps": round(processed / elapsed, 2) if elapsed > 0 else None,
            }
        )
    return {"throughput_over_time": series}


def try_plots(metrics: dict, out_dir: Path) -> list[str]:
    paths = []
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        logger.warning("matplotlib not installed; skipping plots")
        return paths

    # Speedup vs workers
    par = metrics.get("batch", {}).get("parallel") or []
    if par:
        xs = [p["workers"] for p in par]
        ys = [p["speedup"] for p in par]
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.plot(xs, ys, marker="o")
        ax.set_xlabel("Workers")
        ax.set_ylabel("Speedup vs sequential")
        ax.set_title("Batch speedup vs worker count")
        ax.grid(True, alpha=0.3)
        p = out_dir / "speedup_vs_workers.png"
        fig.tight_layout()
        fig.savefig(p, dpi=120)
        plt.close(fig)
        paths.append(str(p))

    # Latency vs rate
    sp = metrics.get("speed", {}).get("speed_latency") or []
    if sp:
        xs = [r["target_rate_eps"] for r in sp]
        ys = [r["avg_event_latency_ms"] for r in sp]
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.plot(xs, ys, marker="s", color="#c44")
        ax.set_xlabel("Target ingest rate (events/s)")
        ax.set_ylabel("Avg event latency (ms)")
        ax.set_title("Speed-layer latency vs ingestion rate")
        ax.grid(True, alpha=0.3)
        p = out_dir / "latency_vs_rate.png"
        fig.tight_layout()
        fig.savefig(p, dpi=120)
        plt.close(fig)
        paths.append(str(p))

    # Throughput over time
    series = metrics.get("throughput", {}).get("throughput_over_time") or []
    if series:
        xs = [p["t"] for p in series]
        ys = [p["eps"] for p in series]
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.plot(xs, ys, color="#2a7")
        ax.set_xlabel("Time (s)")
        ax.set_ylabel("Throughput (events/s)")
        ax.set_title("Throughput over time")
        ax.grid(True, alpha=0.3)
        p = out_dir / "throughput_over_time.png"
        fig.tight_layout()
        fig.savefig(p, dpi=120)
        plt.close(fig)
        paths.append(str(p))

    return paths


def run_all(
    records: int = 2000,
    workers: list[int] | None = None,
    rates: list[float] | None = None,
) -> dict:
    workers = workers or [1, 2, 4]
    rates = rates or [10.0, 50.0, 100.0, 500.0]
    settings.BENCHMARK_OUT.mkdir(parents=True, exist_ok=True)

    events = _load_events(records)
    logger.info("Benchmarking with %d events", len(events))

    metrics = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "records": len(events),
        "batch": bench_batch(events, workers),
        "speed": bench_speed_latency(events[: min(500, len(events))], rates),
        "throughput": bench_throughput_over_time(events[: min(1000, len(events))]),
    }

    plots = try_plots(metrics, settings.BENCHMARK_OUT)
    metrics["plots"] = plots

    out = settings.BENCHMARK_OUT / "metrics.json"
    out.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    logger.info("Wrote %s", out)
    for p in plots:
        logger.info("Plot %s", p)
    return metrics


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="SpaceX analytics benchmarks")
    p.add_argument("--records", type=int, default=2000)
    p.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    p.add_argument("--rates", type=float, nargs="+", default=[10, 50, 100, 500])
    args = p.parse_args(argv)
    run_all(records=args.records, workers=args.workers, rates=args.rates)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
