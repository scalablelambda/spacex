#!/usr/bin/env bash
# Deploy CloudFormation stack (requires AWS credentials configured)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STACK_NAME="${STACK_NAME:-spacex-lambda-analytics}"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
TEMPLATE="$ROOT/infrastructure/template.yaml"

echo "Validating template..."
aws cloudformation validate-template --template-body "file://$TEMPLATE" --region "$REGION" >/dev/null

# Default VPC public subnets (required for ASG)
if [[ -z "${SUBNET_IDS:-}" ]]; then
  SUBNET_IDS=$(aws ec2 describe-subnets \
    --filters Name=default-for-az,Values=true \
    --region "$REGION" \
    --query "Subnets[].SubnetId" \
    --output text | tr '\t' ',')
fi
echo "Subnets: $SUBNET_IDS"

echo "Deploying stack $STACK_NAME in $REGION ..."
aws cloudformation deploy \
  --template-file "$TEMPLATE" \
  --stack-name "$STACK_NAME" \
  --capabilities CAPABILITY_NAMED_IAM \
  --region "$REGION" \
  --parameter-overrides \
    ProjectName="$STACK_NAME" \
    AsgMinSize=1 \
    AsgMaxSize=4 \
    AsgDesiredCapacity=1 \
    TargetCPU=60 \
    ScaleOutCooldown=60 \
    ScaleInCooldown=300 \
    KinesisShardCount=1 \
    SubnetIds="$SUBNET_IDS"

echo "Stack outputs:"
aws cloudformation describe-stacks \
  --stack-name "$STACK_NAME" \
  --region "$REGION" \
  --query "Stacks[0].Outputs" \
  --output table
