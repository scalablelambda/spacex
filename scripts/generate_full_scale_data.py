#!/usr/bin/env python3
# Build a large launch dataset by amplifying sample/API history for load tests.
# Writes data/sample/launches_full.json (does not replace the base 166-record sample).

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.spacex_client import fetch_launches
from config import settings


def amplify(launches: list[dict], target: int) -> list[dict]:
    if not launches:
        raise RuntimeError("No base launches to amplify")
    out: list[dict] = []
    i = 0
    while len(out) < target:
        base = launches[i % len(launches)]
        rec = copy.deepcopy(base)
        n = len(out) + 1
        # Unique ids so stream/batch treat each as a distinct event
        dig = hashlib.md5(f"{base.get('id')}-{n}".encode()).hexdigest()[:24]
        rec["id"] = dig
        rec["flight_number"] = n
        rec["name"] = f"{base.get('name', 'Mission')}-r{n}"
        # Stagger unix times slightly so year/order still vary
        if rec.get("date_unix"):
            rec["date_unix"] = int(rec["date_unix"]) + (n % 10_000)
        out.append(rec)
        i += 1
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Generate full-scale SpaceX-shaped dataset")
    p.add_argument("--target", type=int, default=10_000, help="Number of launch records")
    p.add_argument(
        "--out",
        type=Path,
        default=settings.SAMPLE_DIR / "launches_full.json",
    )
    p.add_argument("--force-sample", action="store_true", default=True)
    args = p.parse_args(argv)

    base = fetch_launches(force_sample=args.force_sample)
    print(f"Base launches: {len(base)}")
    full = amplify(base, args.target)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(full), encoding="utf-8")
    size_mb = args.out.stat().st_size / (1024 * 1024)
    print(f"Wrote {len(full)} records → {args.out} ({size_mb:.2f} MB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
