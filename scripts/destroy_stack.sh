#!/usr/bin/env bash
# Delete CloudFormation stack (requires AWS credentials)
set -euo pipefail
STACK_NAME="${STACK_NAME:-spacex-lambda-analytics}"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"

echo "Deleting stack $STACK_NAME ..."
aws cloudformation delete-stack --stack-name "$STACK_NAME" --region "$REGION"
aws cloudformation wait stack-delete-complete --stack-name "$STACK_NAME" --region "$REGION"
echo "Deleted."
