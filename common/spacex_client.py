# SpaceX API client with fallback to cached sample data.
# Primary: https://api.spacexdata.com/v4
# Fallback: data/sample/launches.json

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import requests

from config import settings

logger = logging.getLogger(__name__)


def _load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def fetch_launches(force_sample: bool = False) -> list[dict]:
    if not force_sample:
        try:
            resp = requests.get(
                settings.SPACEX_LAUNCHES_URL,
                timeout=settings.API_TIMEOUT_SEC,
            )
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list) and data:
                logger.info("Fetched %d launches from live SpaceX API", len(data))
                rockets = {r["id"]: r for r in fetch_rockets(force_sample=False)}
                for launch in data:
                    rid = launch.get("rocket")
                    if rid and "rocket_name" not in launch:
                        launch["rocket_name"] = rockets.get(rid, {}).get("name", "Unknown")
                return data
        except Exception as exc:  # noqa: BLE001
            logger.warning("Live SpaceX API unavailable (%s); using sample cache", exc)

    path = settings.SAMPLE_LAUNCHES_PATH
    if not path.exists():
        raise FileNotFoundError(
            f"Sample launches not found at {path}. Run scripts/generate_sample_data.py"
        )
    data = _load_json(path)
    logger.info("Loaded %d launches from sample cache %s", len(data), path)
    return data


def fetch_rockets(force_sample: bool = False) -> list[dict]:
    if not force_sample:
        try:
            resp = requests.get(
                settings.SPACEX_ROCKETS_URL,
                timeout=settings.API_TIMEOUT_SEC,
            )
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list) and data:
                return data
        except Exception as exc:  # noqa: BLE001
            logger.warning("Rockets API unavailable (%s); using sample", exc)
    path = settings.SAMPLE_ROCKETS_PATH
    if path.exists():
        return _load_json(path)
    return []


def normalize_launch_event(launch: dict, event_ts: float | None = None) -> dict:
    # Flatten launch record into a stream event; event_ts is used for windowing
    import time

    cores = launch.get("cores") or [{}]
    core0 = cores[0] if cores else {}
    failures = launch.get("failures") or []
    return {
        "event_type": "launch",
        "event_ts": event_ts if event_ts is not None else time.time(),
        "id": launch.get("id"),
        "flight_number": launch.get("flight_number"),
        "name": launch.get("name"),
        "date_utc": launch.get("date_utc"),
        "date_unix": launch.get("date_unix"),
        "success": launch.get("success"),
        "upcoming": launch.get("upcoming", False),
        "rocket_id": launch.get("rocket"),
        "rocket_name": launch.get("rocket_name") or "Unknown",
        "launchpad_id": launch.get("launchpad"),
        "launchpad_name": launch.get("launchpad_name") or "Unknown",
        "launchpad_region": launch.get("launchpad_region") or "Unknown",
        "failure_reason": failures[0].get("reason") if failures else None,
        "core_reused": bool(core0.get("reused")),
        "landing_success": core0.get("landing_success"),
        "landing_attempt": core0.get("landing_attempt"),
        "landing_type": core0.get("landing_type"),
        "core_flight": core0.get("flight"),
        "crew_count": len(launch.get("crew") or []),
        "payload_count": len(launch.get("payloads") or []),
        "details": (launch.get("details") or "")[:500],
    }
