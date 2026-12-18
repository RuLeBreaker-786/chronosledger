output "lake_bucket" {
  value = aws_s3_bucket.lake.id
}

output "ingest_queue_url" {
  value = aws_sqs_queue.ingest.url
}

output "dlq_url" {
  value = aws_sqs_queue.dlq.url
}

output "eventbridge_dlq_url" {
  value = aws_sqs_queue.events_dlq.url
}

output "lambda_function" {
  value = aws_lambda_function.processor.function_name
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "analyst_role_arn" {
  value = aws_iam_role.analyst.arn
}
