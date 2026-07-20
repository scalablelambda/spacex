#!/usr/bin/env bash
# Deploy infrastructure with Terraform
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF_DIR="$ROOT/infrastructure/terraform"
export AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
export AWS_DEFAULT_REGION="$AWS_REGION"

echo "=== Identity ==="
aws sts get-caller-identity

mkdir -p "$TF_DIR/build"
cd "$TF_DIR"

terraform init -input=false
terraform apply -auto-approve -input=false

echo ""
echo "=== Outputs ==="
terraform output
terraform output -raw env_exports > "$ROOT/.aws_env"
echo "Wrote $ROOT/.aws_env — source it before tests"
echo "DEPLOY_OK"
