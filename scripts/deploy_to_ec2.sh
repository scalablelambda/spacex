#!/usr/bin/env bash
# Package code to S3 and install Streamlit dashboard on a running EC2 worker.
# Requires: AWS credentials, STACK_NAME, and either INSTANCE_ID or auto-discover ASG instance.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
STACK_NAME="${STACK_NAME:-spacex-lambda-analytics}"

echo "Resolving stack outputs..."
BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='DataBucketName'].OutputValue" --output text)
ASG=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" \
  --query "Stacks[0].Outputs[?OutputKey=='WorkerASGName'].OutputValue" --output text)

if [[ -z "$BUCKET" || "$BUCKET" == "None" ]]; then
  echo "ERROR: stack $STACK_NAME not found or no bucket output" >&2
  exit 1
fi

echo "Packaging code → s3://${BUCKET}/deploy/code.tar.gz"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
tar -czf "$TMP/code.tar.gz" \
  --exclude='.venv' \
  --exclude='__pycache__' \
  --exclude='.pytest_cache' \
  --exclude='data/stream' \
  -C "$ROOT" .
aws s3 cp "$TMP/code.tar.gz" "s3://${BUCKET}/deploy/code.tar.gz" --region "$REGION"
aws s3 cp "$ROOT/scripts/spacex-dashboard.service" "s3://${BUCKET}/deploy/spacex-dashboard.service" --region "$REGION"

INSTANCE_ID="${INSTANCE_ID:-}"
if [[ -z "$INSTANCE_ID" ]]; then
  INSTANCE_ID=$(aws autoscaling describe-auto-scaling-groups \
    --auto-scaling-group-names "$ASG" --region "$REGION" \
    --query "AutoScalingGroups[0].Instances[?LifecycleState=='InService'].InstanceId | [0]" \
    --output text)
fi

if [[ -z "$INSTANCE_ID" || "$INSTANCE_ID" == "None" ]]; then
  echo "ERROR: no InService instance in ASG $ASG. Set INSTANCE_ID=i-xxxx" >&2
  exit 1
fi

echo "Installing on instance $INSTANCE_ID ..."
COMMANDS=$(cat <<EOF
set -euxo pipefail
sudo mkdir -p /opt/spacex/code
cd /opt/spacex
aws s3 cp s3://${BUCKET}/deploy/code.tar.gz /tmp/code.tar.gz --region ${REGION}
sudo tar -xzf /tmp/code.tar.gz -C /opt/spacex/code
cd /opt/spacex/code
sudo chown -R ec2-user:ec2-user /opt/spacex
python3 -m venv /opt/spacex/code/.venv
/opt/spacex/code/.venv/bin/pip install -q -r /opt/spacex/code/requirements.txt
# env file (bucket/stream already on instance from user-data; refresh)
sudo tee /opt/spacex/env.sh >/dev/null <<'ENVEOF'
export SPACEX_MODE=aws
export AWS_DEFAULT_REGION=${REGION}
export AWS_REGION=${REGION}
export SPACEX_S3_BUCKET=${BUCKET}
export SPACEX_KINESIS_STREAM=${STACK_NAME}-launches
export SPACEX_DDB_SPEED=${STACK_NAME}-speed-views
export SPACEX_PROJECT=${STACK_NAME}
export PYTHONPATH=/opt/spacex/code
ENVEOF
aws s3 cp s3://${BUCKET}/deploy/spacex-dashboard.service /tmp/spacex-dashboard.service --region ${REGION}
sudo cp /tmp/spacex-dashboard.service /etc/systemd/system/spacex-dashboard.service
sudo systemctl daemon-reload
sudo systemctl enable spacex-dashboard
sudo systemctl restart spacex-dashboard
sudo systemctl --no-pager status spacex-dashboard || true
EOF
)

aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters "commands=$(echo "$COMMANDS" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read().splitlines()))')" \
  --region "$REGION" \
  --output text \
  --query "Command.CommandId" > /tmp/ssm_cmd_id.txt 2>/dev/null || {
  echo "SSM send-command failed (agent may be missing). Use SSH instead:"
  echo "  scp code.tar.gz ec2-user@<ip>:"
  echo "  ssh ec2-user@<ip>  # then extract, venv, systemd"
  exit 1
}

CMD_ID=$(cat /tmp/ssm_cmd_id.txt)
echo "SSM CommandId=$CMD_ID"
echo "Waiting for command..."
aws ssm wait command-executed --command-id "$CMD_ID" --instance-id "$INSTANCE_ID" --region "$REGION" || true
aws ssm get-command-invocation --command-id "$CMD_ID" --instance-id "$INSTANCE_ID" --region "$REGION" \
  --query "[Status,StandardOutputContent,StandardErrorContent]" --output text || true

PUB_IP=$(aws ec2 describe-instances --instance-ids "$INSTANCE_ID" --region "$REGION" \
  --query "Reservations[0].Instances[0].PublicIpAddress" --output text)
echo ""
echo "Dashboard URL: http://${PUB_IP}:8501"
echo "If unreachable, confirm SG allows TCP 8501 and instance is public."
