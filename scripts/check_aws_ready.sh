#!/usr/bin/env bash
# Quick gate: are AWS credentials usable for this project?
set -euo pipefail
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"

echo "Checking AWS credentials (region=$REGION)..."
if ! command -v aws >/dev/null 2>&1; then
  echo "FAIL: aws CLI not installed. Install AWS CLI v2 first."
  exit 1
fi

if ! aws sts get-caller-identity --region "$REGION" ; then
  echo ""
  echo "FAIL: credentials not working."
  echo "AWS Academy typical flow:"
  echo "  1. Open Learner Lab → Start Lab"
  echo "  2. AWS Details → show AWS CLI credentials"
  echo "  3. Paste into terminal, e.g.:"
  echo "       export AWS_ACCESS_KEY_ID=..."
  echo "       export AWS_SECRET_ACCESS_KEY=..."
  echo "       export AWS_SESSION_TOKEN=..."
  echo "       export AWS_DEFAULT_REGION=us-east-1"
  echo "  4. Re-run: bash code/scripts/check_aws_ready.sh"
  exit 1
fi

echo "OK — credentials valid. You can run:"
echo "  cd code && bash scripts/aws_full_scale_test.sh"
echo "Optional scale env vars:"
echo "  FULL_RECORDS=10000 PRODUCER_EVENTS=5000 PRODUCER_RATE=50"
