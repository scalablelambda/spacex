# Central configuration for SpaceX Lambda Architecture analytics.
# Modes: local (file stream) | aws (Kinesis + S3 + DynamoDB + Athena)

from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
CODE_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = CODE_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
SAMPLE_DIR = DATA_DIR / "sample"
LOCAL_STREAM_DIR = DATA_DIR / "stream"
LOCAL_BATCH_OUT = DATA_DIR / "batch_views"
LOCAL_SPEED_OUT = DATA_DIR / "speed_views"
LOCAL_SERVING_OUT = DATA_DIR / "serving_views"
BENCHMARK_OUT = CODE_ROOT / "benchmarks" / "output"

for _d in (
    RAW_DIR,
    SAMPLE_DIR,
    LOCAL_STREAM_DIR,
    LOCAL_BATCH_OUT,
    LOCAL_SPEED_OUT,
    LOCAL_SERVING_OUT,
    BENCHMARK_OUT,
):
    _d.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Runtime mode
# ---------------------------------------------------------------------------
MODE = os.getenv("SPACEX_MODE", "local").lower()  # local | aws
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
PROJECT_NAME = os.getenv("SPACEX_PROJECT", "spacex-lambda-analytics")

# ---------------------------------------------------------------------------
# SpaceX API
# ---------------------------------------------------------------------------
SPACEX_API_BASE = os.getenv("SPACEX_API_BASE", "https://api.spacexdata.com/v4")
SPACEX_LAUNCHES_URL = f"{SPACEX_API_BASE}/launches"
SPACEX_ROCKETS_URL = f"{SPACEX_API_BASE}/rockets"
SPACEX_LAUNCHPADS_URL = f"{SPACEX_API_BASE}/launchpads"
API_TIMEOUT_SEC = float(os.getenv("SPACEX_API_TIMEOUT", "20"))
# Cached dataset used when live API is unreachable
SAMPLE_LAUNCHES_PATH = SAMPLE_DIR / "launches.json"
SAMPLE_ROCKETS_PATH = SAMPLE_DIR / "rockets.json"

# ---------------------------------------------------------------------------
# Producer / stream simulation
# ---------------------------------------------------------------------------
PRODUCER_RATE_EPS = float(os.getenv("SPACEX_PRODUCER_RATE", "5.0"))
PRODUCER_LOOP = os.getenv("SPACEX_PRODUCER_LOOP", "true").lower() == "true"
PRODUCER_MAX_EVENTS = int(os.getenv("SPACEX_PRODUCER_MAX_EVENTS", "0"))  # 0 = unlimited
LOCAL_STREAM_FILE = LOCAL_STREAM_DIR / "events.jsonl"

# ---------------------------------------------------------------------------
# AWS resource names (must match CloudFormation outputs / parameters)
# ---------------------------------------------------------------------------
KINESIS_STREAM_NAME = os.getenv("SPACEX_KINESIS_STREAM", f"{PROJECT_NAME}-launches")
KINESIS_SHARD_COUNT = int(os.getenv("SPACEX_KINESIS_SHARDS", "1"))
S3_BUCKET = os.getenv("SPACEX_S3_BUCKET", f"{PROJECT_NAME}-data")
S3_RAW_PREFIX = "raw/launches/"
S3_BATCH_PREFIX = "batch/views/"
S3_SPEED_PREFIX = "speed/views/"
S3_BENCHMARK_PREFIX = "benchmarks/"
DYNAMODB_SPEED_TABLE = os.getenv("SPACEX_DDB_SPEED", f"{PROJECT_NAME}-speed-views")
DYNAMODB_WINDOW_TABLE = os.getenv("SPACEX_DDB_WINDOW", f"{PROJECT_NAME}-window-state")
ATHENA_DATABASE = os.getenv("SPACEX_ATHENA_DB", "spacex_analytics")
ATHENA_OUTPUT = f"s3://{S3_BUCKET}/athena-results/"

# ---------------------------------------------------------------------------
# Speed layer windows (seconds)
# ---------------------------------------------------------------------------
SPEED_WINDOWS_SEC = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
}
SPEED_MICROBATCH_SEC = float(os.getenv("SPACEX_SPEED_MICROBATCH", "2.0"))
# Flag when recent 5m success rate is lower than historical by this margin
ANOMALY_SUCCESS_DROP = float(os.getenv("SPACEX_ANOMALY_DROP", "0.25"))

# ---------------------------------------------------------------------------
# Batch layer
# ---------------------------------------------------------------------------
SPARK_APP_NAME = "SpaceXBatchAnalytics"
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
BATCH_PARTITIONS = int(os.getenv("SPACEX_BATCH_PARTITIONS", "4"))

# ---------------------------------------------------------------------------
# Serving / dashboard
# ---------------------------------------------------------------------------
SERVING_HOST = os.getenv("SPACEX_SERVING_HOST", "0.0.0.0")
SERVING_PORT = int(os.getenv("SPACEX_SERVING_PORT", "8080"))

# ---------------------------------------------------------------------------
# Auto-scaling defaults (mirrored in CloudFormation)
# ---------------------------------------------------------------------------
ASG_MIN_SIZE = 1
ASG_MAX_SIZE = 4
ASG_DESIRED = 1
ASG_TARGET_CPU = 60.0  # percent — target tracking
ASG_SCALE_OUT_COOLDOWN = 60  # seconds
ASG_SCALE_IN_COOLDOWN = 300  # seconds


def is_local() -> bool:
    return MODE == "local"


def ensure_dirs() -> None:
    for d in (
        RAW_DIR,
        SAMPLE_DIR,
        LOCAL_STREAM_DIR,
        LOCAL_BATCH_OUT,
        LOCAL_SPEED_OUT,
        LOCAL_SERVING_OUT,
        BENCHMARK_OUT,
    ):
        d.mkdir(parents=True, exist_ok=True)
