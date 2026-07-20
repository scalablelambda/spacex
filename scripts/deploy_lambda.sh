#!/usr/bin/env bash
# Package and update the speed-processor Lambda code
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STACK_NAME="${STACK_NAME:-spacex-lambda-analytics}"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
FN_NAME="${FN_NAME:-${STACK_NAME}-speed-processor}"
BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT

cp "$ROOT/lambda_functions/speed_processor/handler.py" "$BUILD/"
(
  cd "$BUILD"
  zip -q function.zip handler.py
)

aws lambda update-function-code \
  --function-name "$FN_NAME" \
  --zip-file "fileb://$BUILD/function.zip" \
  --region "$REGION"

echo "Updated Lambda $FN_NAME"
