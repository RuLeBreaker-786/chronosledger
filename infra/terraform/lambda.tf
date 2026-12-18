# pandas + pyarrow come from the AWS-managed "AWS SDK for pandas" layer (looked up via SSM public
# parameter, so no hand-copied ARNs). Our own code is tiny and zipped straight from the repo.
data "aws_ssm_parameter" "pandas_layer" {
  count = var.pandas_layer_arn_override == "" ? 1 : 0
  name  = "/aws/service/aws-sdk-pandas/${var.sdk_pandas_version}/py3.12/x86_64/layer-arn"
}

locals {
  pandas_layer_arn = var.pandas_layer_arn_override != "" ? var.pandas_layer_arn_override : data.aws_ssm_parameter.pandas_layer[0].value
  src_root         = "${path.module}/../../src"
}

data "archive_file" "processor" {
  type        = "zip"
  output_path = "${path.module}/build/processor.zip"

  source {
    content  = file("${path.module}/../../lambda_fn/handler.py")
    filename = "handler.py"
  }

  dynamic "source" {
    for_each = fileset(local.src_root, "chronos/*.py")
    content {
      content  = file("${local.src_root}/${source.value}")
      filename = source.value
    }
  }
}

resource "aws_cloudwatch_log_group" "processor" {
  name              = "/aws/lambda/${local.name}-processor"
  retention_in_days = 14
}

resource "aws_lambda_function" "processor" {
  function_name    = "${local.name}-processor"
  role             = aws_iam_role.processor.arn
  runtime          = "python3.12"
  architectures    = ["x86_64"]
  handler          = "handler.handler"
  filename         = data.archive_file.processor.output_path
  source_code_hash = data.archive_file.processor.output_base64sha256
  layers           = [local.pandas_layer_arn]
  memory_size      = var.lambda_memory_mb
  timeout          = var.lambda_timeout_s

  ephemeral_storage { size = 1024 }

  environment {
    variables = {
      LAKE_BUCKET       = aws_s3_bucket.lake.id
      DLQ_URL           = aws_sqs_queue.dlq.url
      METRICS_NAMESPACE = "ChronosLedger"
    }
  }

  logging_config {
    log_format = "Text" # our code already prints JSON + EMF lines
    log_group  = aws_cloudwatch_log_group.processor.name
  }
}

resource "aws_lambda_event_source_mapping" "ingest" {
  event_source_arn        = aws_sqs_queue.ingest.arn
  function_name           = aws_lambda_function.processor.arn
  batch_size              = 1
  function_response_types = ["ReportBatchItemFailures"]
}

# Alarm: processor errors
resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${local.name}-processor-errors"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.processor.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}
