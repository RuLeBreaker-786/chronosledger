# S3 (Object Created under bronze/) -> EventBridge rule -> SQS FIFO -> Lambda
#                                                           |  (maxReceiveCount exceeded / poison)
#                                                           v
#                                                         SQS FIFO DLQ
#
# Why FIFO with ONE message group: files are processed strictly one at a time, so two Lambdas can
# never rewrite the same silver/gold partition concurrently (no lost updates), without needing
# reserved-concurrency=1 (which causes SQS throttling retries). S3 notifications cannot target FIFO
# queues directly, so EventBridge sits in between - and gives us a clean prefix filter too.

resource "aws_sqs_queue" "dlq" {
  name                      = "${local.name}-ingest-dlq.fifo"
  fifo_queue                = true
  message_retention_seconds = 1209600 # 14 days to inspect / redrive
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "ingest" {
  name                        = "${local.name}-ingest.fifo"
  fifo_queue                  = true
  content_based_deduplication = false # every S3 event has a unique id; replays must be processed
  visibility_timeout_seconds  = var.lambda_timeout_s * 3
  message_retention_seconds   = 345600 # 4 days
  sqs_managed_sse_enabled     = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = 3
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dlq" {
  queue_url = aws_sqs_queue.dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.ingest.arn]
  })
}

resource "aws_cloudwatch_event_rule" "bronze_object_created" {
  name        = "${local.name}-bronze-object-created"
  description = "New raw file in bronze/ of the lake bucket"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.lake.id] }
      object = { key = [{ prefix = "bronze/" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "to_sqs" {
  rule      = aws_cloudwatch_event_rule.bronze_object_created.name
  target_id = "ingest-queue"
  arn       = aws_sqs_queue.ingest.arn
  sqs_target {
    message_group_id = "lake-writer" # single group => strictly serial processing
  }
  # If EventBridge itself cannot deliver, keep the event instead of losing it
  # (EventBridge DLQs must be STANDARD queues, hence a separate small queue)
  dead_letter_config {
    arn = aws_sqs_queue.events_dlq.arn
  }
  retry_policy {
    maximum_event_age_in_seconds = 3600
    maximum_retry_attempts       = 10
  }
}

# Only this EventBridge rule may send to the queue (and to the DLQ for undeliverable events)
resource "aws_sqs_queue_policy" "ingest" {
  queue_url = aws_sqs_queue.ingest.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowEventBridgeRule"
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.ingest.arn
      Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.bronze_object_created.arn } }
    }]
  })
}

resource "aws_sqs_queue" "events_dlq" {
  name                      = "${local.name}-eventbridge-dlq"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue_policy" "events_dlq" {
  queue_url = aws_sqs_queue.events_dlq.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowEventBridgeDLQ"
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.events_dlq.arn
      Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.bronze_object_created.arn } }
    }]
  })
}

# Alarm: anything lands in the DLQ
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${local.name}-dlq-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}
