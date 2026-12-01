data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "lake" {
  bucket = "${var.project_name}-${var.environment}-${data.aws_caller_identity.current.account_id}"
  force_destroy = false
}
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule { apply_server_side_encryption_by_default { sse_algorithm = "AES256" } }
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_glue_catalog_database" "lake" {
  name = replace("${var.project_name}_${var.environment}", "-", "_")
}

resource "aws_iam_role" "glue" {
  name = "${var.project_name}-${var.environment}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17",
    Statement = [{ Effect = "Allow", Principal = { Service = "glue.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}
resource "aws_iam_role_policy" "lake_access" {
  name = "payments-lake-prefix-access"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17",
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = [aws_s3_bucket.lake.arn] },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], Resource = ["${aws_s3_bucket.lake.arn}/*"] }
    ]
  })
}

resource "aws_cloudwatch_log_group" "glue" {
  name              = "/aws-glue/jobs/${var.project_name}-${var.environment}"
  retention_in_days = 30
}

resource "aws_s3_object" "glue_script" {
  bucket       = aws_s3_bucket.lake.id
  key          = "artifacts/glue_payments_lakehouse.py"
  source       = "${path.module}/../../jobs/glue_payments_lakehouse.py"
  source_hash  = filemd5("${path.module}/../../jobs/glue_payments_lakehouse.py")
  content_type = "text/x-python"
}

resource "aws_glue_job" "payments" {
  name     = "${var.project_name}-${var.environment}"
  role_arn = aws_iam_role.glue.arn
  glue_version = "4.0"
  worker_type = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout = 60
  max_retries = 1
  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }
  default_arguments = {
    "--job-language" = "python"
    "--enable-metrics" = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--continuous-log-logGroup" = aws_cloudwatch_log_group.glue.name
    "--continuous-log-logStreamPrefix" = "payments-lakehouse"
    "--enable-spark-ui" = "true"
    "--spark-event-logs-path" = "s3://${aws_s3_bucket.lake.bucket}/sparkHistory/"
    "--TempDir" = "s3://${aws_s3_bucket.lake.bucket}/temporary/"
  }
  depends_on = [aws_iam_role_policy_attachment.glue_service, aws_iam_role_policy.lake_access]
}
