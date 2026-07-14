# Lambda handler: Kinesis micro-batch → speed window snapshot → DynamoDB / S3

from __future__ import annotations

import base64
import json
import os
import time
from collections import Counter
from decimal import Decimal
from typing import Any

WINDOWS = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
}


def _aggregate(events: list[dict]) -> dict[str, Any]:
    total = len(events)
    succ = sum(1 for e in events if e.get("success") is True)
    fail = sum(1 for e in events if e.get("success") is False)
    rockets = Counter(e.get("rocket_name") or "Unknown" for e in events)
    return {
        "event_count": total,
        "success_count": succ,
        "failure_count": fail,
        "success_rate": round(succ / total, 4) if total else None,
        "top_rockets": [{"rocket": r, "count": c} for r, c in rockets.most_common(5)],
        "by_rocket": dict(rockets),
    }


def _to_dynamo(obj: Any) -> Any:
    return json.loads(json.dumps(obj, default=str), parse_float=Decimal)


def handler(event, context):
    import boto3

    region = os.environ.get("AWS_REGION", "us-east-1")
    table_name = os.environ.get("SPEED_TABLE", "spacex-lambda-analytics-speed-views")
    bucket = os.environ.get("S3_BUCKET", "")
    speed_prefix = os.environ.get("S3_SPEED_PREFIX", "speed/views/")

    records = event.get("Records") or []
    events: list[dict] = []
    now = time.time()
    latencies = []

    for rec in records:
        payload = rec.get("kinesis", {}).get("data") or rec.get("data")
        if not payload:
            continue
        try:
            raw = base64.b64decode(payload) if isinstance(payload, str) else payload
            body = json.loads(raw.decode("utf-8"))
            ets = float(body.get("event_ts") or now)
            latencies.append(max(0.0, (now - ets) * 1000.0))
            events.append(body)
        except Exception:
            continue

    windows = {}
    for name, span in WINDOWS.items():
        cutoff = now - span
        subset = [e for e in events if float(e.get("event_ts") or now) >= cutoff]
        if not subset and events:
            subset = events
        windows[name] = {"window_sec": span, **_aggregate(subset)}

    views = {
        "layer": "speed",
        "view_type": "sliding_windows",
        "source": "lambda_kinesis",
        "computed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "computed_ts": now,
        "processed_total": len(events),
        "events_in_buffer": len(events),
        "last_latency_ms": round(sum(latencies) / len(latencies), 3) if latencies else None,
        "windows": windows,
        "anomaly": {
            "flag": False,
            "message": "See serving merge for historical compare",
        },
    }

    ddb = boto3.resource("dynamodb", region_name=region)
    table = ddb.Table(table_name)
    table.put_item(
        Item={
            "pk": "SPEED_VIEW",
            "sk": "LATEST",
            "payload": _to_dynamo(views),
            "updated_at": views["computed_at"],
        }
    )

    if bucket:
        s3 = boto3.client("s3", region_name=region)
        s3.put_object(
            Bucket=bucket,
            Key=f"{speed_prefix}latest.json",
            Body=json.dumps(views, default=str).encode("utf-8"),
            ContentType="application/json",
        )

    return {"statusCode": 200, "processed": len(events)}
