output "raw_s3_bucket" {
  description = "Raw S3 bucket name"
  value       = aws_s3_bucket.raw.id
}

output "curated_s3_bucket" {
  description = "Curated S3 bucket name"
  value       = aws_s3_bucket.curated.id
}

output "redshift_cluster_endpoint" {
  description = "Redshift cluster endpoint"
  value       = var.create_redshift ? aws_redshift_cluster.main[0].endpoint : null
}

output "redshift_iam_role" {
  description = "IAM role ARN for Redshift S3 access"
  value       = aws_iam_role.redshift.arn
}

output "cdc_capture_iam_role" {
  description = "IAM role ARN for CDC capture service"
  value       = aws_iam_role.cdc_capture.arn
}
