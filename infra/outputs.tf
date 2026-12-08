output "uploads_bucket" {
  value = aws_s3_bucket.uploads.bucket
}

output "ingest_queue_url" {
  value = aws_sqs_queue.ingest.id
}

output "ingest_dlq_url" {
  value = aws_sqs_queue.ingest_dlq.id
}
