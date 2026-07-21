#!/usr/bin/env bash
# Run Streamlit dashboard locally or on EC2
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [[ -f /opt/spacex/env.sh ]]; then
  # shellcheck disable=SC1091
  source /opt/spacex/env.sh
fi

export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export SPACEX_MODE="${SPACEX_MODE:-local}"

if [[ -d "$ROOT/.venv" ]]; then
  # shellcheck disable=SC1091
  source "$ROOT/.venv/bin/activate"
fi

PORT="${PORT:-8501}"
HOST="${HOST:-0.0.0.0}"

echo "Starting Streamlit on http://${HOST}:${PORT} (mode=${SPACEX_MODE})"
exec streamlit run dashboard/app.py \
  --server.port "$PORT" \
  --server.address "$HOST" \
  --server.headless true \
  --browser.gatherUsageStats false
