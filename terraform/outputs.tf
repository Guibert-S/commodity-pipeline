output "data_lake_path" {
  description = "Value for DATA_LAKE_PATH in Airflow and Spark."
  value       = "s3://${aws_s3_bucket.lake.bucket}"
}

output "ecr_repository_url" {
  description = "Where to push the Airflow image (docker tag / docker push)."
  value       = aws_ecr_repository.airflow.repository_url
}

output "pipeline_role_arn" {
  description = "Role the pipeline assumes to access the lake."
  value       = aws_iam_role.pipeline.arn
}
