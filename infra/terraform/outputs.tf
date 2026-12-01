output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.lake.name
}

output "glue_job_name" {
  value = aws_glue_job.payments.name
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}
