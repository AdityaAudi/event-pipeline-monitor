terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "region"      { default = "us-east-1" }
variable "environment" { default = "dev" }
variable "slack_webhook_url" {
  default   = ""
  sensitive = true
}

provider "aws" { region = var.region }

locals {
  prefix  = "pipeline-monitor-${var.environment}"
  pipelines = ["order-processing", "notification", "analytics-ingestion"]
}

# ── SQS Queues ────────────────────────────────────────────────────────────────

resource "aws_sqs_queue" "dlq" {
  for_each                  = toset(local.pipelines)
  name                      = "${each.key}-queue-dlq"
  message_retention_seconds = 1209600  # 14 days
  tags = { Environment = var.environment, ManagedBy = "terraform" }
}

resource "aws_sqs_queue" "main" {
  for_each                   = toset(local.pipelines)
  name                       = "${each.key}-queue"
  visibility_timeout_seconds = 30
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[each.key].arn
    maxReceiveCount     = 3
  })
  tags = { Environment = var.environment, ManagedBy = "terraform" }
}

# ── SNS Alert Topic ───────────────────────────────────────────────────────────

resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}

# ── CloudWatch Alarms ─────────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "queue_depth" {
  for_each            = toset(local.pipelines)
  alarm_name          = "${each.key}-queue-depth"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 100
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  dimensions          = { QueueName = aws_sqs_queue.main[each.key].name }
}

resource "aws_cloudwatch_metric_alarm" "dlq_depth" {
  for_each            = toset(local.pipelines)
  alarm_name          = "${each.key}-dlq-depth"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  dimensions          = { QueueName = aws_sqs_queue.dlq[each.key].name }
}

# ── Outputs ───────────────────────────────────────────────────────────────────

output "queue_urls" {
  value = { for k, v in aws_sqs_queue.main : k => v.url }
}
output "sns_topic_arn" {
  value = aws_sns_topic.alerts.arn
}
