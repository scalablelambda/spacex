# Real-Time SpaceX Launch and Mission Analytics

**Team:** Sai Venkatesh Kumar Pilla (X25100611) · Samuel Satyala (X25100599)  
**Repository:** https://github.com/scalablelambda/spacex  
**Dataset:** [SpaceX API v4](https://api.spacexdata.com/v4)

Scalable Lambda architecture pipeline: continuous launch-event ingestion, parallel **batch** analytics over full history, **speed** sliding-window views over recent data, and a **serving** layer that merges both for dashboards and queries.

### Live deployment (AWS Academy)

| Item | Value |
|------|--------|
| **Streamlit dashboard** | **http://50.17.115.159:8501** |
| Elastic IP | `50.17.115.159` (re-associated to worker instance) |
| S3 bucket | `spacex-lambda-analytics-074383490804-us-east-1` |
| Kinesis | `spacex-lambda-analytics-launches` |
| Athena workgroup / DB | `spacex-lambda-analytics-wg` / `spacex_lambda_analytics_db` |

IaC: Terraform under `infrastructure/terraform/` (uses Academy `LabRole` + `LabInstanceProfile`).

---

## Architecture

```
SpaceX API / sample cache
        │
        ▼
   Producer (Python)
        │
   ┌────┴────┐
   local     Kinesis
   JSONL       │
        ┌──────┴──────┐
        ▼             ▼
   Speed layer    Batch layer
   (1m/5m/15m)    (MapReduce / Spark)
   DynamoDB+S3    S3 views
        └──────┬──────┘
               ▼
        Serving merge
        API + UI :8080
```

### Auto-scaling (EC2 ASG)

| Setting | Value |
|---------|--------|
| Metric | ASG average `CPUUtilization` |
| Target tracking | 60% |
| Scale-out warmup | 60 s |
| Scale-in cooldown (documented) | 300 s |
| Capacity | min 1 · desired 1 · max 4 |
| Kinesis shards | parameter default 1 |

---

## Questions answered

1. **Batch** — Historical success rate by rocket, year, launchpad; failure reasons; core reuse.
2. **Speed** — Launch counts and success rate in the last 1 / 5 / 15 minutes of the stream; top rockets in-window.
3. **Serving** — Recent window vs historical baseline (operational trend).

---

## Project layout

```
code/
  config/              # settings (local | aws)
  common/              # SpaceX client, AWS helpers, logging
  producer/            # stream producer → JSONL or Kinesis
  batch/               # full-history MapReduce / PySpark
  speed/               # sliding-window processor
  serving/             # merge + Flask API / dashboard
  lambda_functions/    # Kinesis-triggered speed handler
  infrastructure/      # CloudFormation
  benchmarks/          # throughput, latency, speedup
  tests/
  scripts/             # local E2E, deploy, destroy
  data/sample/         # offline launch cache
```

---

## Prerequisites

- Python 3.10+
- Optional: Java 11+ and `pyspark` for Spark engine
- AWS CLI + credentials only for cloud deploy (later)

---

## Local run (no AWS)

```bash
cd code
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Full pipeline + tests + benchmarks
chmod +x scripts/*.sh
./scripts/run_local_e2e.sh
```

### Manual pieces

```bash
export SPACEX_MODE=local
export PYTHONPATH=.

# Stream events (Ctrl+C to stop looping)
python3 producer/stream_producer.py --mode local --force-sample --truncate-local --rate 10

# Speed layer (tail stream)
python3 speed/stream_processor.py --mode local --duration 30

# Batch
python3 batch/spark_batch_job.py --engine python --workers 4

# Streamlit dashboard (primary UI — batch / speed / merge / performance)
./scripts/run_dashboard.sh
# open http://localhost:8501

# Optional lightweight Flask API
python3 serving/api.py
# open http://localhost:8080
```

### Dashboard pages (maps to pipeline outputs)

| Page | Shows |
|------|--------|
| Overview | KPIs, yearly batch chart, sliding-window counts, top rockets |
| Batch layer | Full-history success rates, rockets, regions, failures, compute mode |
| Speed layer | 1m / 5m / 15m windows, latency, anomaly |
| Serving merge | Q1–Q3 answers (history ∪ recent trend) |
| Performance | Speedup vs workers, latency vs rate, throughput over time |
| Pipeline status | Mode, ASG scaling params, data-flow diagram |

### Host dashboard on EC2 (after stack deploy)

```bash
# packages code to S3, installs venv + systemd Streamlit on ASG instance
./scripts/deploy_to_ec2.sh
# open http://<ec2-public-ip>:8501  (SG port 8501 open in template)
```


### Tests & benchmarks

```bash
pytest tests/ -q
python3 benchmarks/run_benchmarks.py
# outputs → benchmarks/output/
```

---

## AWS deploy (after credentials)

```bash
export AWS_REGION=us-east-1   # or your Academy region
export SPACEX_MODE=aws

# 1. Infrastructure
./scripts/deploy_stack.sh

# 2. Update Lambda package with real handler
./scripts/deploy_lambda.sh

# 3. Export stack outputs into env (bucket, stream, tables)
#    then run producer against Kinesis:
python3 producer/stream_producer.py --mode aws --force-sample --rate 5 --max-events 500

# 4. Batch (writes to S3 when SPACEX_S3_BUCKET is set)
export SPACEX_S3_BUCKET=<from stack output>
python3 batch/spark_batch_job.py --mode aws --workers 4

# Tear down
./scripts/destroy_stack.sh
```

Environment variables of interest:

| Variable | Purpose |
|----------|---------|
| `SPACEX_MODE` | `local` or `aws` |
| `SPACEX_KINESIS_STREAM` | stream name |
| `SPACEX_S3_BUCKET` | data lake bucket |
| `SPACEX_DDB_SPEED` | speed views table |
| `SPACEX_PRODUCER_RATE` | events/sec |
| `SPACEX_BATCH_PARTITIONS` | parallel workers |

---

## API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | liveness |
| GET | `/api/batch` | batch views |
| GET | `/api/speed` | speed windows |
| GET | `/api/serving` | merged view |
| GET | `/api/questions` | Q1–Q3 answers |
| GET | `/` | dashboard |

---

## Scalability notes

- **Data parallelism:** batch MapReduce partitions / process pool; Spark `parallelize` when enabled.
- **Task parallelism:** EC2 ASG workers (producer, long-lived speed consumer, batch jobs).
- **Ingestion scale:** raise Kinesis shard count and producer rate for load tests.
- **Speed path:** Lambda event source mapping (batch window 2s, parallelization factor 2) plus optional ASG consumer for continuous buffers.
