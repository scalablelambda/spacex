#!/usr/bin/env bash
# Local end-to-end: produce → speed → batch → merge (no AWS credentials)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
export SPACEX_MODE=local
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"

echo "==> Truncate local stream"
rm -f data/stream/events.jsonl
mkdir -p data/stream data/batch_views data/speed_views data/serving_views

echo "==> Produce sample stream (one pass, 166 events max from sample)"
python3 producer/stream_producer.py --mode local --force-sample --no-loop --truncate-local --rate 200

echo "==> Speed layer (once)"
python3 speed/stream_processor.py --mode local --once

echo "==> Batch layer"
python3 batch/spark_batch_job.py --engine python --workers 4

echo "==> Serving merge"
python3 -c "from serving.merge import merge_views; import json; print(json.dumps(merge_views()['real_time_questions'], indent=2))"

echo "==> Unit tests"
python3 -m pytest tests/ -q

echo "==> Benchmarks (quick)"
python3 benchmarks/run_benchmarks.py --records 800 --workers 1 2 4 --rates 50 200

echo "==> E2E OK"
ls -la data/batch_views/latest.json data/speed_views/latest.json data/serving_views/latest.json
test -s data/batch_views/latest.json
test -s data/speed_views/latest.json
test -s data/serving_views/latest.json
echo "All local gates passed."
