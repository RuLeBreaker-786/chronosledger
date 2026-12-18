# Glue Data Catalog tables over the lake + Athena workgroup (serverless SQL serving).
# Partition PROJECTION: Athena computes partition locations from the query's WHERE clause, so there
# is no crawler to run/pay for, no MSCK REPAIR, and filtering one month only touches one S3 prefix.

resource "aws_glue_catalog_database" "lake" {
  name = replace("${local.name}_lake", "-", "_")
}

locals {
  bucket_uri = "s3://${aws_s3_bucket.lake.id}"

  ts = "timestamp"
  tables = {
    silver_orders = {
      path = "silver/orders"
      cols = { order_id = "string", customer_id = "string", order_status = "string",
        order_purchase_timestamp = local.ts, order_approved_at = local.ts, order_delivered_carrier_date = local.ts,
      order_delivered_customer_date = local.ts, order_estimated_delivery_date = local.ts }
      order = ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
      "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"]
    }
    silver_order_items = {
      path  = "silver/order_items"
      cols  = { order_id = "string", order_item_id = "bigint", product_id = "string", seller_id = "string", shipping_limit_date = local.ts, price = "double", freight_value = "double" }
      order = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"]
    }
    silver_order_payments = {
      path  = "silver/order_payments"
      cols  = { order_id = "string", payment_sequential = "bigint", payment_type = "string", payment_installments = "bigint", payment_value = "double" }
      order = ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"]
    }
    silver_customers = {
      path  = "silver/customers"
      cols  = { customer_id = "string", customer_unique_id = "string", customer_zip_code_prefix = "string", customer_city = "string", customer_state = "string" }
      order = ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"]
    }
    fact_order_reconciliation = {
      path = "gold/fact_order_reconciliation"
      cols = { order_id = "string", customer_id = "string", customer_unique_id = "string", customer_city = "string",
        customer_state                = "string", order_status = "string", order_purchase_timestamp = local.ts,
        order_delivered_customer_date = local.ts, order_estimated_delivery_date = local.ts, item_count = "bigint",
        expected_total                = "double", payment_count = "bigint", paid_total = "double", amount_diff = "double",
        reconciliation_status         = "string", is_late_delivery = "boolean", delivery_delay_days = "double",
      previous_reconciliation_status = "string", status_batch_id = "string", status_changed_at = local.ts }
      order = ["order_id", "customer_id", "customer_unique_id", "customer_city", "customer_state", "order_status",
        "order_purchase_timestamp", "order_delivered_customer_date", "order_estimated_delivery_date", "item_count",
        "expected_total", "payment_count", "paid_total", "amount_diff", "reconciliation_status", "is_late_delivery",
      "delivery_delay_days", "previous_reconciliation_status", "status_batch_id", "status_changed_at"]
    }
    agg_state_monthly_kpis = {
      path = "gold/agg_state_monthly_kpis"
      cols = { customer_state = "string", total_orders = "bigint", total_expected_total = "double",
        total_paid_total      = "double", unique_customers = "bigint", mismatch_orders = "bigint",
        unpaid_pending_orders = "bigint", delivered_orders = "bigint", late_orders = "bigint",
      avg_delivery_delay_days = "double", mismatch_rate_pct = "double", late_delivery_rate_pct = "double" }
      order = ["customer_state", "total_orders", "total_expected_total", "total_paid_total", "unique_customers",
        "mismatch_orders", "unpaid_pending_orders", "delivered_orders", "late_orders", "avg_delivery_delay_days",
      "mismatch_rate_pct", "late_delivery_rate_pct"]
    }
  }
}

resource "aws_glue_catalog_table" "lake" {
  for_each      = local.tables
  name          = each.key
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                          = "TRUE"
    classification                    = "parquet"
    "parquet.compression"             = "SNAPPY"
    "projection.enabled"              = "true"
    "projection.purchase_year.type"   = "enum"
    "projection.purchase_year.values" = "0,2016,2017,2018,2019,2020" # 0 = not-yet-matched / orphan
    "projection.purchase_month.type"  = "integer"
    "projection.purchase_month.range" = "0,12"
    "storage.location.template"       = "${local.bucket_uri}/${each.value.path}/purchase_year=$${purchase_year}/purchase_month=$${purchase_month}/"
  }

  partition_keys {
    name = "purchase_year"
    type = "int"
  }
  partition_keys {
    name = "purchase_month"
    type = "int"
  }

  storage_descriptor {
    location      = "${local.bucket_uri}/${each.value.path}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    dynamic "columns" {
      for_each = each.value.order
      content {
        name = columns.value
        type = each.value.cols[columns.value]
      }
    }
  }
}

resource "aws_glue_catalog_table" "quarantine" {
  name          = "quarantine"
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"
  parameters = {
    EXTERNAL                         = "TRUE"
    classification                   = "parquet"
    "projection.enabled"             = "true"
    "projection.source_table.type"   = "enum"
    "projection.source_table.values" = "orders,order_items,order_payments,customers"
    "storage.location.template"      = "${local.bucket_uri}/quarantine/source_table=$${source_table}/"
  }
  partition_keys {
    name = "source_table"
    type = "string"
  }
  storage_descriptor {
    location      = "${local.bucket_uri}/quarantine/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns {
      name = "batch_id"
      type = "string"
    }
    columns {
      name = "source_file"
      type = "string"
    }
    columns {
      name = "source_row_number"
      type = "bigint"
    }
    columns {
      name = "error_reason"
      type = "string"
    }
    columns {
      name = "raw_record"
      type = "string"
    }
    columns {
      name = "quarantined_at"
      type = "timestamp"
    }
  }
}

resource "aws_athena_workgroup" "lake" {
  name          = "${local.name}-wg"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.id}/results/"
      encryption_configuration { encryption_option = "SSE_S3" }
    }
  }
}

# Saved queries for the live demo (visible in Athena console -> Saved queries)
resource "aws_athena_named_query" "demo" {
  for_each  = fileset("${path.module}/../../sql/athena", "*.sql")
  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.lake.id
  database  = aws_glue_catalog_database.lake.name
  query     = file("${path.module}/../../sql/athena/${each.value}")
}
