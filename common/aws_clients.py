# Lazy AWS client factory. Safe to import in local mode.

from __future__ import annotations

import logging
from functools import lru_cache
from typing import Any

from config import settings

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def session():
    import boto3

    return boto3.Session(region_name=settings.AWS_REGION)


def kinesis():
    return session().client("kinesis")


def s3():
    return session().client("s3")


def dynamodb_resource():
    return session().resource("dynamodb")


def cloudwatch():
    return session().client("cloudwatch")


def put_metric(name: str, value: float, unit: str = "Count", dims: dict | None = None) -> None:
    # Best-effort custom metric; no-op on failure in local/dev
    if settings.is_local():
        return
    try:
        dimensions = [{"Name": k, "Value": str(v)} for k, v in (dims or {}).items()]
        cloudwatch().put_metric_data(
            Namespace="SpaceXLambdaAnalytics",
            MetricData=[
                {
                    "MetricName": name,
                    "Value": value,
                    "Unit": unit,
                    "Dimensions": dimensions
                    or [{"Name": "Project", "Value": settings.PROJECT_NAME}],
                }
            ],
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("CloudWatch metric skipped: %s", exc)


def s3_put_json(bucket: str, key: str, obj: Any) -> None:
    import json

    s3().put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(obj, default=str).encode("utf-8"),
        ContentType="application/json",
    )


def s3_put_bytes(
    bucket: str, key: str, body: bytes, content_type: str = "application/octet-stream"
) -> None:
    s3().put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
