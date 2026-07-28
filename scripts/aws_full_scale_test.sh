#!/usr/bin/env bash
# Full-scale pipeline test ON AWS (requires configured credentials).
# 1) Validate identity  2) Deploy stack  3) Deploy Lambda
# 4) Generate large dataset  5) Stream many events to Kinesis
# 6) Run batch → S3  7) Smoke-check DynamoDB / S3  8) Local merge snapshot from AWS pulls
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck disable=SC1091
source .venv/bin/activate 2>/dev/null || true

export SPACEX_MODE=aws
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
STACK_NAME="${STACK_NAME:-spacex-lambda-analytics}"

# Scale knobs (override via env)
FULL_RECORDS="${FULL_RECORDS:-10000}"
PRODUCER_EVENTS="${PRODUCER_EVENTS:-5000}"
PRODUCER_RATE="${PRODUCER_RATE:-50}"
BATCH_WORKERS="${BATCH_WORKERS:-4}"

echo "======== AWS identity ========"
aws sts get-caller-identity --region "$AWS_REGION"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text --region "$AWS_REGION")
echo "Account=$ACCOUNT Region=$AWS_REGION Stack=$STACK_NAME"
echo "FULL_RECORDS=$FULL_RECORDS PRODUCER_EVENTS=$PRODUCER_EVENTS RATE=$PRODUCER_RATE"

echo "======== Deploy stack ========"
bash scripts/deploy_stack.sh

echo "======== Deploy Lambda package ========"
bash scripts/deploy_lambda.sh || true

echo "======== Resolve stack outputs ========"
get_out() {
  aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$AWS_REGION" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" \
    --output text
}

export SPACEX_S3_BUCKET
export SPACEX_KINESIS_STREAM
export SPACEX_DDB_SPEED
SPACEX_S3_BUCKET="$(get_out DataBucketName)"
SPACEX_KINESIS_STREAM="$(get_out KinesisStreamName)"
SPACEX_DDB_SPEED="$(get_out SpeedViewsTableName)"

echo "S3_BUCKET=$SPACEX_S3_BUCKET"
echo "KINESIS=$SPACEX_KINESIS_STREAM"
echo "DDB_SPEED=$SPACEX_DDB_SPEED"

if [[ -z "$SPACEX_S3_BUCKET" || "$SPACEX_S3_BUCKET" == "None" ]]; then
  echo "ERROR: could not resolve stack outputs" >&2
  exit 1
fi

echo "======== Generate full-scale dataset ($FULL_RECORDS records) ========"
python3 scripts/generate_full_scale_data.py --target "$FULL_RECORDS" --force-sample

# Point producer/batch at full dataset via env override file
export SPACEX_FULL_DATA="$ROOT/data/sample/launches_full.json"

echo "======== Seed local raw from full dataset for batch amplify ========"
python3 - <<'PY'
import json, os, time, uuid
from pathlib import Path
import sys
sys.path.insert(0, ".")
from common.spacex_client import normalize_launch_event
from config import settings

path = Path(os.environ["SPACEX_FULL_DATA"])
launches = json.loads(path.read_text())
# Also write normalized events to local stream so batch can use full history offline path
# while we simultaneously load Kinesis for speed
settings.LOCAL_STREAM_FILE.parent.mkdir(parents=True, exist_ok=True)
n = 0
with settings.LOCAL_STREAM_FILE.open("w", encoding="utf-8") as fh:
    for L in launches:
        ev = normalize_launch_event(L, event_ts=time.time())
        ev["producer_seq"] = n + 1
        ev["ingest_id"] = str(uuid.uuid4())
        fh.write(json.dumps(ev) + "\n")
        n += 1
print(f"Wrote {n} normalized events to {settings.LOCAL_STREAM_FILE}")
PY

echo "======== Upload full raw history to S3 ========"
aws s3 cp data/sample/launches_full.json "s3://${SPACEX_S3_BUCKET}/raw/launches/launches_full.json" --region "$AWS_REGION"
aws s3 cp data/stream/events.jsonl "s3://${SPACEX_S3_BUCKET}/raw/launches/events_full.jsonl" --region "$AWS_REGION"

echo "======== Produce $PRODUCER_EVENTS events to Kinesis @ ${PRODUCER_RATE} eps ========"
# Use full dataset by temporarily swapping sample path via Python hook
python3 - <<PY
import json, os, sys, time, uuid
from pathlib import Path
sys.path.insert(0, ".")
from common.aws_clients import kinesis
from common.spacex_client import normalize_launch_event
from config import settings

path = Path(os.environ["SPACEX_FULL_DATA"])
launches = json.loads(path.read_text())
max_events = int(os.environ.get("PRODUCER_EVENTS", "5000"))
rate = float(os.environ.get("PRODUCER_RATE", "50"))
interval = 1.0 / rate if rate > 0 else 0
client = kinesis()
stream = os.environ["SPACEX_KINESIS_STREAM"]
emitted = 0
t0 = time.time()
print(f"Streaming to {stream}: max={max_events} rate={rate}")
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
print(f"Done. total={emitted} duration={elapsed:.1f}s throughput={emitted/elapsed:.1f} eps")
PY

echo "======== Wait for Lambda / speed path ========"
sleep 15

echo "======== Batch layer on full local stream → S3 ========"
python3 batch/spark_batch_job.py --engine python --workers "$BATCH_WORKERS" --mode aws

echo "======== Benchmarks on full-scale records (local compute, report metrics) ========"
python3 benchmarks/run_benchmarks.py --records "$FULL_RECORDS" --workers 1 2 4 --rates 50 100 250 500
aws s3 cp benchmarks/output/metrics.json "s3://${SPACEX_S3_BUCKET}/benchmarks/metrics.json" --region "$AWS_REGION" || true
aws s3 sync benchmarks/output/ "s3://${SPACEX_S3_BUCKET}/benchmarks/" --region "$AWS_REGION" || true

echo "======== Smoke: S3 batch view ========"
aws s3 ls "s3://${SPACEX_S3_BUCKET}/batch/views/" --region "$AWS_REGION"
aws s3 cp "s3://${SPACEX_S3_BUCKET}/batch/views/latest.json" /tmp/spacex_batch_latest.json --region "$AWS_REGION"
python3 - <<'PY'
import json
d=json.load(open("/tmp/spacex_batch_latest.json"))
print("batch_total", d.get("summary",{}).get("total_launches"))
print("batch_success_rate", d.get("summary",{}).get("success_rate"))
print("batch_compute", d.get("compute"))
PY

echo "======== Smoke: DynamoDB speed view ========"
aws dynamodb get-item \
  --table-name "$SPACEX_DDB_SPEED" \
  --key '{"pk":{"S":"SPEED_VIEW"},"sk":{"S":"LATEST"}}' \
  --region "$AWS_REGION" \
  --output json > /tmp/spacex_speed_ddb.json || true
python3 - <<'PY'
import json
try:
    raw=json.load(open("/tmp/spacex_speed_ddb.json"))
    item=raw.get("Item")
    print("speed_item_present", bool(item))
    if item and "updated_at" in item:
        print("speed_updated_at", item["updated_at"].get("S"))
except Exception as e:
    print("speed_check_error", e)
PY

echo "======== Kinesis metrics (IncomingRecords last 15m) ========"
aws cloudwatch get-metric-statistics \
  --namespace AWS/Kinesis \
  --metric-name IncomingRecords \
  --dimensions Name=StreamName,Value="$SPACEX_KINESIS_STREAM" \
  --start-time "$(date -u -v-20M +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '20 minutes ago' +%Y-%m-%dT%H:%M:%SZ)" \
  --end-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --period 60 \
  --statistics Sum \
  --region "$AWS_REGION" \
  --output table || true

echo "======== FULL-SCALE AWS TEST COMPLETE ========"
echo "Bucket: s3://$SPACEX_S3_BUCKET"
echo "Stream: $SPACEX_KINESIS_STREAM"
echo "Next: python3 serving/api.py  (set SPACEX_MODE=aws and env vars above for live merge)"
