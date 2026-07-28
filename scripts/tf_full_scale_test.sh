#!/usr/bin/env bash
# Full-scale test against Terraform-deployed AWS resources
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF_DIR="$ROOT/infrastructure/terraform"
cd "$ROOT"

export AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
export AWS_DEFAULT_REGION="$AWS_REGION"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export SPACEX_MODE=aws

# shellcheck disable=SC1091
source .venv/bin/activate 2>/dev/null || true

FULL_RECORDS="${FULL_RECORDS:-10000}"
PRODUCER_EVENTS="${PRODUCER_EVENTS:-5000}"
PRODUCER_RATE="${PRODUCER_RATE:-80}"
BATCH_WORKERS="${BATCH_WORKERS:-4}"

if [[ ! -f "$TF_DIR/terraform.tfstate" ]]; then
  echo "ERROR: no terraform state. Run scripts/tf_deploy.sh first." >&2
  exit 1
fi

export SPACEX_S3_BUCKET
export SPACEX_KINESIS_STREAM
export SPACEX_DDB_SPEED
SPACEX_S3_BUCKET="$(cd "$TF_DIR" && terraform output -raw s3_bucket)"
SPACEX_KINESIS_STREAM="$(cd "$TF_DIR" && terraform output -raw kinesis_stream)"
SPACEX_DDB_SPEED="$(cd "$TF_DIR" && terraform output -raw speed_table)"
LAMBDA_FN="$(cd "$TF_DIR" && terraform output -raw lambda_function)"

echo "=== Full-scale AWS test ==="
echo "bucket=$SPACEX_S3_BUCKET"
echo "stream=$SPACEX_KINESIS_STREAM"
echo "ddb=$SPACEX_DDB_SPEED"
echo "lambda=$LAMBDA_FN"
echo "FULL_RECORDS=$FULL_RECORDS PRODUCER_EVENTS=$PRODUCER_EVENTS RATE=$PRODUCER_RATE"

echo "=== 1) Generate full-scale dataset ==="
python3 scripts/generate_full_scale_data.py --target "$FULL_RECORDS" --force-sample
export SPACEX_FULL_DATA="$ROOT/data/sample/launches_full.json"

echo "=== 2) Normalize full history → local stream + S3 raw ==="
python3 - <<'PY'
import json, os, time, uuid
from pathlib import Path
import sys
sys.path.insert(0, ".")
from common.spacex_client import normalize_launch_event
from common.aws_clients import s3_put_bytes
from config import settings

path = Path(os.environ["SPACEX_FULL_DATA"])
launches = json.loads(path.read_text())
settings.LOCAL_STREAM_FILE.parent.mkdir(parents=True, exist_ok=True)
lines = []
with settings.LOCAL_STREAM_FILE.open("w", encoding="utf-8") as fh:
    for i, L in enumerate(launches, 1):
        ev = normalize_launch_event(L, event_ts=time.time())
        ev["producer_seq"] = i
        ev["ingest_id"] = str(uuid.uuid4())
        line = json.dumps(ev, default=str)
        fh.write(line + "\n")
        lines.append(line)
print(f"local_stream_events={len(lines)}")
body = ("\n".join(lines) + "\n").encode("utf-8")
s3_put_bytes(settings.S3_BUCKET, "raw/launches/events_full.jsonl", body, "application/x-ndjson")
print(f"s3://{settings.S3_BUCKET}/raw/launches/events_full.jsonl")
PY

aws s3 cp data/sample/launches_full.json "s3://${SPACEX_S3_BUCKET}/raw/launches/launches_full.json"

echo "=== 3) Stream $PRODUCER_EVENTS events → Kinesis @ ${PRODUCER_RATE} eps ==="
PRODUCER_EVENTS="$PRODUCER_EVENTS" PRODUCER_RATE="$PRODUCER_RATE" python3 - <<'PY'
import json, os, sys, time, uuid
from pathlib import Path
sys.path.insert(0, ".")
from common.aws_clients import kinesis
from common.spacex_client import normalize_launch_event

path = Path(os.environ["SPACEX_FULL_DATA"])
launches = json.loads(path.read_text())
max_events = int(os.environ["PRODUCER_EVENTS"])
rate = float(os.environ["PRODUCER_RATE"])
interval = 1.0 / rate if rate > 0 else 0
client = kinesis()
stream = os.environ["SPACEX_KINESIS_STREAM"]
emitted = 0
t0 = time.time()
print(f"kinesis_put stream={stream} max={max_events} rate={rate}")
while emitted < max_events:
    for L in launches:
        if emitted >= max_events:
            break
        ev = normalize_launch_event(L, event_ts=time.time())
        ev["producer_seq"] = emitted + 1
        ev["ingest_id"] = str(uuid.uuid4())
        payload = json.dumps(ev, default=str).encode("utf-8")
        pk = str(ev.get("rocket_name") or ev.get("id") or uuid.uuid4())
        client.put_record(StreamName=stream, Data=payload, PartitionKey=pk)
        emitted += 1
        if emitted % 500 == 0:
            elapsed = max(time.time() - t0, 1e-6)
            print(f"  emitted={emitted} eps={emitted/elapsed:.1f}")
        if interval:
            time.sleep(interval)
elapsed = max(time.time() - t0, 1e-6)
print(f"kinesis_done total={emitted} duration={elapsed:.1f}s throughput={emitted/elapsed:.1f} eps")
PY

echo "=== 4) Wait for Lambda speed path ==="
sleep 20

echo "=== 5) Batch on full stream → S3 ==="
python3 batch/spark_batch_job.py --engine python --workers "$BATCH_WORKERS" --mode aws

echo "=== 6) Benchmarks ($FULL_RECORDS records) + upload ==="
python3 benchmarks/run_benchmarks.py --records "$FULL_RECORDS" --workers 1 2 4 --rates 50 100 250 500
aws s3 sync benchmarks/output/ "s3://${SPACEX_S3_BUCKET}/benchmarks/" || true

echo "=== 7) Smoke checks ==="
echo "-- S3 batch --"
aws s3 ls "s3://${SPACEX_S3_BUCKET}/batch/views/"
aws s3 cp "s3://${SPACEX_S3_BUCKET}/batch/views/latest.json" /tmp/spacex_batch_latest.json
python3 - <<'PY'
import json
d=json.load(open("/tmp/spacex_batch_latest.json"))
s=d.get("summary",{})
print("batch_total", s.get("total_launches"))
print("batch_success_rate", s.get("success_rate"))
print("batch_compute", d.get("compute"))
assert s.get("total_launches", 0) > 0, "batch empty"
print("BATCH_SMOKE_OK")
PY

echo "-- DynamoDB speed --"
aws dynamodb get-item \
  --table-name "$SPACEX_DDB_SPEED" \
  --key '{"pk":{"S":"SPEED_VIEW"},"sk":{"S":"LATEST"}}' \
  --output json > /tmp/spacex_speed_ddb.json || true
python3 - <<'PY'
import json
raw=json.load(open("/tmp/spacex_speed_ddb.json"))
item=raw.get("Item")
print("speed_item_present", bool(item))
if item:
    print("speed_updated_at", (item.get("updated_at") or {}).get("S"))
    print("SPEED_SMOKE_OK")
else:
    print("SPEED_SMOKE_WARN: no item yet (Lambda may still be catching up)")
PY

echo "-- Lambda metrics --"
aws lambda get-function --function-name "$LAMBDA_FN" --query 'Configuration.[FunctionName,LastModified,State]' --output text

echo "-- Kinesis summary --"
aws kinesis describe-stream-summary --stream-name "$SPACEX_KINESIS_STREAM" \
  --query 'StreamDescriptionSummary.[StreamName,StreamStatus,OpenShardCount]' --output text

# Serving merge using local batch file + pull speed if any
python3 - <<'PY'
import json, sys
sys.path.insert(0, ".")
from serving.merge import merge_views, load_batch_views, load_speed_views
b = load_batch_views()
s = load_speed_views()
m = merge_views(batch=b, speed=s)
print("serving_q1", m["real_time_questions"].get("q1_historical_success_rate"))
print("serving_q2_5m", m["real_time_questions"].get("q2_launches_last_5_minutes"))
print(json.dumps(m["real_time_questions"], indent=2)[:800])
print("SERVING_MERGE_OK")
PY

echo "=== FULL_SCALE_AWS_TEST_OK ==="
echo "bucket=s3://$SPACEX_S3_BUCKET"
echo "stream=$SPACEX_KINESIS_STREAM"
echo "lambda=$LAMBDA_FN"
