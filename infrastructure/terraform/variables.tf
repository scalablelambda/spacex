variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project_name" {
  type    = string
  default = "spacex-lambda-analytics"
}

variable "instance_type" {
  type    = string
  default = "t3.medium"
}

variable "kinesis_shard_count" {
  type    = number
  default = 1
}

variable "asg_min" {
  type    = number
  default = 1
}

variable "asg_max" {
  type    = number
  default = 4
}

variable "asg_desired" {
  type    = number
  default = 1
}

variable "target_cpu" {
  type    = number
  default = 60
}

variable "scale_out_warmup" {
  type    = number
  default = 60
}

# Amazon Linux 2023 x86_64 in us-east-1 (override for other regions)
variable "ami_id" {
  type    = string
  default = "ami-0b8dddb344dc74379"
}

# AWS Academy Learner Lab — pre-created roles (cannot iam:CreateRole)
variable "lab_role_name" {
  type    = string
  default = "LabRole"
}

variable "lab_instance_profile_name" {
  type    = string
  default = "LabInstanceProfile"
}
