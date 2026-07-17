# SpaceX Lambda Architecture — Terraform (AWS Academy compatible)
# Uses existing LabRole + LabInstanceProfile (no iam:CreateRole)

data "aws_caller_identity" "current" {}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

# Academy pre-provisioned roles (cannot create IAM roles in Learner Lab)
data "aws_iam_role" "lab" {
  name = var.lab_role_name
}

data "aws_iam_instance_profile" "lab" {
  name = var.lab_instance_profile_name
}

locals {
  name   = var.project_name
  bucket = "${var.project_name}-${data.aws_caller_identity.current.account_id}-${var.aws_region}"
  tags = {
    Project = var.project_name
    Managed = "terraform"
  }
}

# ------------------------------------------------------------------
# S3 data lake
# ------------------------------------------------------------------
resource "aws_s3_bucket" "data" {
  bucket        = local.bucket
  force_destroy = true
  tags          = local.tags
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# ------------------------------------------------------------------
# Kinesis ingestion
# ------------------------------------------------------------------
resource "aws_kinesis_stream" "launches" {
  name             = "${local.name}-launches"
  shard_count      = var.kinesis_shard_count
  retention_period = 24
  tags             = local.tags
}

# ------------------------------------------------------------------
# DynamoDB speed views
# ------------------------------------------------------------------
resource "aws_dynamodb_table" "speed_views" {
  name         = "${local.name}-speed-views"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  tags = local.tags
}

resource "aws_dynamodb_table" "window_state" {
  name         = "${local.name}-window-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }
  tags = local.tags
}

# ------------------------------------------------------------------
# Lambda speed processor (LabRole)
# ------------------------------------------------------------------
data "archive_file" "speed_lambda" {
  type        = "zip"
  source_file = "${path.module}/../../lambda_functions/speed_processor/handler.py"
  output_path = "${path.module}/build/speed_processor.zip"
}

resource "aws_lambda_function" "speed_processor" {
  function_name    = "${local.name}-speed-processor"
  role             = data.aws_iam_role.lab.arn
  handler          = "handler.handler"
  runtime          = "python3.12"
  filename         = data.archive_file.speed_lambda.output_path
  source_code_hash = data.archive_file.speed_lambda.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      SPEED_TABLE     = aws_dynamodb_table.speed_views.name
      S3_BUCKET       = aws_s3_bucket.data.bucket
      S3_SPEED_PREFIX = "speed/views/"
      PROJECT_NAME    = local.name
    }
  }
  tags = local.tags
}

resource "aws_lambda_event_source_mapping" "kinesis_to_speed" {
  event_source_arn                   = aws_kinesis_stream.launches.arn
  function_name                      = aws_lambda_function.speed_processor.arn
  starting_position                  = "LATEST"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 2
  parallelization_factor             = 2
}

# ------------------------------------------------------------------
# Security group
# ------------------------------------------------------------------
resource "aws_security_group" "worker" {
  name        = "${local.name}-worker-sg"
  description = "SpaceX analytics workers"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    description = "Streamlit dashboard"
    from_port   = 8501
    to_port     = 8501
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    description = "Optional Flask API"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = local.tags
}

# ------------------------------------------------------------------
# Elastic IP — stable public address for Streamlit dashboard
# ASG instances re-associate this EIP on boot (allow-reassociation)
# ------------------------------------------------------------------
resource "aws_eip" "dashboard" {
  domain = "vpc"
  tags = merge(local.tags, {
    Name = "${local.name}-dashboard-eip"
  })
}

# ------------------------------------------------------------------
# EC2 Launch template + ASG (LabInstanceProfile)
# ------------------------------------------------------------------
resource "aws_launch_template" "worker" {
  name_prefix   = "${local.name}-lt-"
  image_id      = var.ami_id
  instance_type = var.instance_type

  iam_instance_profile {
    name = data.aws_iam_instance_profile.lab.name
  }

  vpc_security_group_ids = [aws_security_group.worker.id]

  # First boot of each new instance: bootstrap Streamlit + enable systemd (auto-start on reboot)
  user_data = base64encode(<<-EOF
    #!/bin/bash
    set -euxo pipefail
    exec > >(tee /var/log/spacex-user-data.log) 2>&1
    dnf install -y python3 python3-pip git || yum install -y python3 python3-pip git || true
    export AWS_DEFAULT_REGION=${var.aws_region}
    export AWS_REGION=${var.aws_region}
    export SPACEX_S3_BUCKET=${aws_s3_bucket.data.bucket}
    mkdir -p /opt/spacex
    aws s3 cp s3://${aws_s3_bucket.data.bucket}/deploy/ec2_bootstrap_dashboard.sh /opt/spacex/ec2_bootstrap_dashboard.sh --region ${var.aws_region}
    chmod +x /opt/spacex/ec2_bootstrap_dashboard.sh
    SPACEX_S3_BUCKET=${aws_s3_bucket.data.bucket} AWS_DEFAULT_REGION=${var.aws_region} bash /opt/spacex/ec2_bootstrap_dashboard.sh
    # Elastic IP for stable URL :8501
    TOKEN=$$(curl -sX PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600" || true)
    if [ -n "$$TOKEN" ]; then
      INSTANCE_ID=$$(curl -s -H "X-aws-ec2-metadata-token: $$TOKEN" http://169.254.169.254/latest/meta-data/instance-id)
    else
      INSTANCE_ID=$$(curl -s http://169.254.169.254/latest/meta-data/instance-id)
    fi
    aws ec2 associate-address --instance-id "$$INSTANCE_ID" --allocation-id ${aws_eip.dashboard.id} --allow-reassociation --region ${var.aws_region} || true
    echo user_data_complete
  EOF
  )

  tag_specifications {
    resource_type = "instance"
    tags = merge(local.tags, { Name = "${local.name}-worker" })
  }
}

resource "aws_autoscaling_group" "worker" {
  name                      = "${local.name}-worker-asg"
  min_size                  = var.asg_min
  max_size                  = var.asg_max
  desired_capacity          = var.asg_desired
  vpc_zone_identifier       = data.aws_subnets.default.ids
  health_check_type         = "EC2"
  health_check_grace_period = 120

  launch_template {
    id      = aws_launch_template.worker.id
    version = "$Latest"
  }

  tag {
    key                 = "Name"
    value               = "${local.name}-worker"
    propagate_at_launch = true
  }
  tag {
    key                 = "Project"
    value               = local.name
    propagate_at_launch = true
  }
}

# Associate EIP to current running worker (also done in user_data on new boots)
data "aws_instances" "workers" {
  instance_tags = {
    Name = "${local.name}-worker"
  }
  instance_state_names = ["running", "pending"]
  depends_on           = [aws_autoscaling_group.worker]
}

resource "aws_eip_association" "dashboard" {
  count         = length(data.aws_instances.workers.ids) > 0 ? 1 : 0
  instance_id   = sort(data.aws_instances.workers.ids)[0]
  allocation_id = aws_eip.dashboard.id
}

resource "aws_autoscaling_policy" "cpu_target" {
  name                      = "${local.name}-cpu-target"
  autoscaling_group_name    = aws_autoscaling_group.worker.name
  policy_type               = "TargetTrackingScaling"
  estimated_instance_warmup = var.scale_out_warmup

  target_tracking_configuration {
    predefined_metric_specification {
      predefined_metric_type = "ASGAverageCPUUtilization"
    }
    target_value = var.target_cpu
  }
}

resource "aws_cloudwatch_metric_alarm" "cpu_high" {
  alarm_name          = "${local.name}-cpu-high"
  alarm_description   = "Worker ASG CPU above target ${var.target_cpu}%"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "CPUUtilization"
  namespace           = "AWS/EC2"
  period              = 60
  statistic           = "Average"
  threshold           = var.target_cpu
  treat_missing_data  = "notBreaching"

  dimensions = {
    AutoScalingGroupName = aws_autoscaling_group.worker.name
  }
  tags = local.tags
}
