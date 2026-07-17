output "aws_region" {
  value = var.aws_region
}

output "account_id" {
  value = data.aws_caller_identity.current.account_id
}

output "s3_bucket" {
  value = aws_s3_bucket.data.bucket
}

output "kinesis_stream" {
  value = aws_kinesis_stream.launches.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.launches.arn
}

output "speed_table" {
  value = aws_dynamodb_table.speed_views.name
}

output "window_table" {
  value = aws_dynamodb_table.window_state.name
}

output "lambda_function" {
  value = aws_lambda_function.speed_processor.function_name
}

output "asg_name" {
  value = aws_autoscaling_group.worker.name
}

output "security_group_id" {
  value = aws_security_group.worker.id
}

output "elastic_ip" {
  description = "Stable public IP for Streamlit dashboard"
  value       = aws_eip.dashboard.public_ip
}

output "elastic_ip_allocation_id" {
  value = aws_eip.dashboard.id
}

output "dashboard_url" {
  value = "http://${aws_eip.dashboard.public_ip}:8501"
}

output "auto_scaling_summary" {
  value = "TargetTracking CPUUtilization=${var.target_cpu}%; min=${var.asg_min} max=${var.asg_max} desired=${var.asg_desired}; scale_out_warmup=${var.scale_out_warmup}s; kinesis_shards=${var.kinesis_shard_count}; eip=${aws_eip.dashboard.public_ip}"
}

output "env_exports" {
  value = <<-EOT
    export AWS_REGION=${var.aws_region}
    export AWS_DEFAULT_REGION=${var.aws_region}
    export SPACEX_MODE=aws
    export SPACEX_PROJECT=${var.project_name}
    export SPACEX_S3_BUCKET=${aws_s3_bucket.data.bucket}
    export SPACEX_KINESIS_STREAM=${aws_kinesis_stream.launches.name}
    export SPACEX_DDB_SPEED=${aws_dynamodb_table.speed_views.name}
  EOT
}
