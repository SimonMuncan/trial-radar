# Explanations: one message per significant trial change, sent by the change
# detection sweep (ingest Lambda). The explain Lambda that consumes the queue
# is added with phase 2, step 5; until then messages wait here, and pending
# changes are sent again by the daily reconciliation. docs/architecture.md.

locals {
  explain_function_name = "${local.name}-explain"

  # One LLM call per message. Bedrock answers in 1-3 s; locally Ollama on CPU
  # takes 4-23 s per call (22.7 s cold) and queues the 2 concurrent calls.
  explain_timeout_seconds = 60
  # AWS recommends at least 6 x the function timeout for an SQS trigger. The
  # app's stale-claim threshold uses the same 360 s.
  explain_visibility_seconds = 6 * local.explain_timeout_seconds
  explain_max_receive_count  = 5
}

resource "aws_sqs_queue" "explain_dlq" {
  name                      = "${local.name}-explain-dlq"
  message_retention_seconds = 1209600 # 14 days, to inspect and redrive
}

resource "aws_sqs_queue" "explain" {
  name                       = "${local.name}-explain"
  visibility_timeout_seconds = local.explain_visibility_seconds
  receive_wait_time_seconds  = 20

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.explain_dlq.arn
    maxReceiveCount     = local.explain_max_receive_count
  })
}
