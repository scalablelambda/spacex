# Athena + Glue for SQL serving over S3 batch views

resource "aws_glue_catalog_database" "spacex" {
  name        = replace("${var.project_name}_db", "-", "_")
  description = "SpaceX analytics Athena database"
}

resource "aws_s3_object" "athena_results_placeholder" {
  bucket  = aws_s3_bucket.data.id
  key     = "athena-results/.keep"
  content = ""
}

resource "aws_athena_workgroup" "spacex" {
  name = "${var.project_name}-wg"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data.bucket}/athena-results/"
    }
  }

  force_destroy = true
  tags          = local.tags
}

# External table over newline-delimited JSON batch view folder (JSON files)
resource "aws_glue_catalog_table" "batch_views" {
  name          = "batch_views"
  database_name = aws_glue_catalog_database.spacex.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL              = "TRUE"
    "classification"      = "json"
    "projection.enabled"  = "false"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data.bucket}/batch/views/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      name                  = "json"
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
      parameters = {
        "ignore.malformed.json" = "true"
      }
    }

    columns {
      name = "layer"
      type = "string"
    }
    columns {
      name = "view_type"
      type = "string"
    }
    columns {
      name = "generated_at"
      type = "string"
    }
  }
}

output "athena_workgroup" {
  value = aws_athena_workgroup.spacex.name
}

output "athena_database" {
  value = aws_glue_catalog_database.spacex.name
}

output "athena_query_example" {
  value = "SELECT * FROM ${aws_glue_catalog_database.spacex.name}.batch_views LIMIT 10;"
}
