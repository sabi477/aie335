# The module's outputs: the root module reads them as module.data_lake.<name>.
output "bucket_name" {
  value = aws_s3_bucket.data_lake.bucket
}

output "bucket_arn" {
  value = aws_s3_bucket.data_lake.arn
}
