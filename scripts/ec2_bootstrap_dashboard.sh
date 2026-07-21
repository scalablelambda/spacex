#!/bin/bash
# Install/repair Streamlit + enable systemd so it auto-starts on every EC2 boot.
set -euxo pipefail

REGION="${AWS_DEFAULT_REGION:-us-east-1}"
BUCKET="${SPACEX_S3_BUCKET:-spacex-lambda-analytics-074383490804-us-east-1}"
APP_ROOT=/opt/spacex/code
VENV="${APP_ROOT}/.venv"
LOG=/var/log/spacex-bootstrap.log

mkdir -p /var/log /opt/spacex
exec >>"$LOG" 2>&1
echo "==== bootstrap $(date -u +%Y-%m-%dT%H:%M:%SZ) ===="

export AWS_DEFAULT_REGION="$REGION"
export AWS_REGION="$REGION"

# Install or repair application
NEED_INSTALL=0
if [[ ! -x "${VENV}/bin/streamlit" ]]; then NEED_INSTALL=1; fi
if [[ ! -f "${APP_ROOT}/dashboard/app.py" ]]; then NEED_INSTALL=1; fi

if [[ "$NEED_INSTALL" -eq 1 ]]; then
  echo "Installing application from S3..."
  aws s3 cp "s3://${BUCKET}/deploy/code.tar.gz" /tmp/spacex-code.tar.gz --region "$REGION"
  rm -rf "${APP_ROOT}"
  mkdir -p "${APP_ROOT}"
  tar -xzf /tmp/spacex-code.tar.gz -C "${APP_ROOT}"
  aws s3 cp "s3://${BUCKET}/deploy/app.py" "${APP_ROOT}/dashboard/app.py" --region "$REGION" || true
  chown -R ec2-user:ec2-user /opt/spacex
  python3 -m venv "$VENV"
  "${VENV}/bin/pip" install -q -U pip
  "${VENV}/bin/pip" install -q -r "${APP_ROOT}/requirements.txt"
fi

mkdir -p \
  "${APP_ROOT}/data/batch_views" \
  "${APP_ROOT}/data/speed_views" \
  "${APP_ROOT}/data/serving_views" \
  "${APP_ROOT}/benchmarks/output"

aws s3 cp "s3://${BUCKET}/batch/views/latest.json" "${APP_ROOT}/data/batch_views/latest.json" --region "$REGION" || true
aws s3 cp "s3://${BUCKET}/speed/views/latest.json" "${APP_ROOT}/data/speed_views/latest.json" --region "$REGION" || true
aws s3 sync "s3://${BUCKET}/benchmarks/" "${APP_ROOT}/benchmarks/output/" --region "$REGION" || true
chown -R ec2-user:ec2-user /opt/spacex

cat >/opt/spacex/env.sh <<EOF
export SPACEX_MODE=aws
export AWS_DEFAULT_REGION=${REGION}
export AWS_REGION=${REGION}
export SPACEX_S3_BUCKET=${BUCKET}
export SPACEX_KINESIS_STREAM=spacex-lambda-analytics-launches
export SPACEX_DDB_SPEED=spacex-lambda-analytics-speed-views
export SPACEX_PROJECT=spacex-lambda-analytics
export PYTHONPATH=${APP_ROOT}
EOF

# systemd unit — enabled so it starts on every EC2 start
cat >/etc/systemd/system/spacex-dashboard.service <<UNIT
[Unit]
Description=SpaceX Streamlit Dashboard (auto-start on boot)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ec2-user
WorkingDirectory=/opt/spacex/code
Environment=SPACEX_MODE=aws
Environment=AWS_DEFAULT_REGION=${REGION}
Environment=AWS_REGION=${REGION}
Environment=SPACEX_S3_BUCKET=${BUCKET}
Environment=SPACEX_KINESIS_STREAM=spacex-lambda-analytics-launches
Environment=SPACEX_DDB_SPEED=spacex-lambda-analytics-speed-views
Environment=SPACEX_PROJECT=spacex-lambda-analytics
Environment=PYTHONPATH=/opt/spacex/code
ExecStartPre=/bin/bash -c 'aws s3 cp s3://${BUCKET}/batch/views/latest.json /opt/spacex/code/data/batch_views/latest.json --region ${REGION} || true'
ExecStartPre=/bin/bash -c 'aws s3 cp s3://${BUCKET}/speed/views/latest.json /opt/spacex/code/data/speed_views/latest.json --region ${REGION} || true'
ExecStart=/opt/spacex/code/.venv/bin/streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true --browser.gatherUsageStats false
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable spacex-dashboard.service
systemctl restart spacex-dashboard.service || systemctl start spacex-dashboard.service
sleep 5
systemctl is-active spacex-dashboard.service || true
curl -sS -m 5 -o /dev/null -w "local_http=%{http_code}\n" http://127.0.0.1:8501/ || true
echo "bootstrap_done"
