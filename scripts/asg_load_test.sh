#!/usr/bin/env bash
# Generate CPU load on ASG workers via SSM to encourage target-tracking scale-out
set -euo pipefail
export AWS_REGION="${AWS_REGION:-us-east-1}"
ASG="${ASG_NAME:-spacex-lambda-analytics-worker-asg}"
DURATION="${LOAD_SECONDS:-300}"

echo "ASG=$ASG duration=${DURATION}s"
aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$ASG" \
  --query 'AutoScalingGroups[0].{Min:MinSize,Max:MaxSize,Desired:DesiredCapacity,Instances:Instances[*].[InstanceId,LifecycleState]}' --output json

IDS=$(aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$ASG" \
  --query 'AutoScalingGroups[0].Instances[?LifecycleState==`InService`].InstanceId' --output text)
echo "Targets: $IDS"

LOAD_CMD='stress-ng --cpu 0 --timeout '"$DURATION"'s || (yum install -y stress || dnf install -y stress; stress --cpu $(nproc) --timeout '"$DURATION"'s) || (python3 - <<"PY"
import multiprocessing, time, os
end=time.time()+int(os.environ.get("LOAD_SECONDS","300"))
def burn():
  while time.time()<end:
    x=0
    for i in range(10**6):
      x+=i*i
procs=[multiprocessing.Process(target=burn) for _ in range(os.cpu_count() or 2)]
[p.start() for p in procs]
[p.join() for p in procs]
print("load_done")
PY
)'

for id in $IDS; do
  echo "Sending load to $id"
  aws ssm send-command \
    --instance-ids "$id" \
    --document-name "AWS-RunShellScript" \
    --timeout-seconds $((DURATION + 120)) \
    --parameters commands=["export LOAD_SECONDS=$DURATION","$LOAD_CMD"] \
    --query 'Command.CommandId' --output text
done

echo "Load started. Watching ASG desired capacity for ${DURATION}s..."
for i in $(seq 1 $((DURATION/15 + 4))); do
  aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$ASG" \
    --query 'AutoScalingGroups[0].{Desired:DesiredCapacity,Instances:length(Instances),InService:length(Instances[?LifecycleState==`InService`])}' --output text
  # Activity
  aws autoscaling describe-scaling-activities --auto-scaling-group-name "$ASG" --max-items 3 \
    --query 'Activities[*].[StartTime,StatusCode,Description]' --output text 2>/dev/null | head -5
  sleep 15
done

echo "ASG_LOAD_TEST_DONE"
aws autoscaling describe-scaling-activities --auto-scaling-group-name "$ASG" --max-items 10 \
  --query 'Activities[*].[StartTime,StatusCode,Cause]' --output table
