output "bucket_name" {
  description = "Name of the S3 data lake bucket"
  value       = aws_s3_bucket.data_lake.id
}

output "bucket_arn" {
  description = "ARN of the S3 data lake bucket"
  value       = aws_s3_bucket.data_lake.arn
}

output "pipeline_role_arn" {
  description = "ARN of the pipeline IAM role"
  value       = aws_iam_role.pipeline_role.arn
}