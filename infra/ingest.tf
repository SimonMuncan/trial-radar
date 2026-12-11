# Ingestion: the ingest queue drives the ingest Lambda one message at a time
# (page chains, the daily plan, manual starts). docs/architecture.md, Ingestion.

locals {
  ingest_function_name = "${local.name}-ingest"

  # Worst case of one page is ~110 s (3 attempts x 30 s + 20 s of waits).
  ingest_timeout_seconds = 180
  # AWS recommends at least 6 x the function timeout for an SQS trigger.
  # visibility x maxReceiveCount (5,400 s) must stay below the app's
  # sync_stale_after_seconds (7,200 s), or a page still being retried
  # would look dead and be resumed twice.
  ingest_visibility_seconds = 6 * local.ingest_timeout_seconds
  ingest_max_receive_count  = 5
}

# --- Queues

resource "aws_sqs_queue" "ingest_dlq" {
  name                      = "${local.name}-ingest-dlq"
  message_retention_seconds = 1209600 # 14 days, to inspect and redrive
}

resource "aws_sqs_queue" "ingest" {
  name                       = "${local.name}-ingest"
  visibility_timeout_seconds = local.ingest_visibility_seconds
  receive_wait_time_seconds  = 20

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.ingest_dlq.arn
    maxReceiveCount     = local.ingest_max_receive_count
  })
}

# --- Lambda: its own logs; consumes the queue and sends the next page to it.

resource "aws_cloudwatch_log_group" "ingest" {
  name              = "/aws/lambda/${local.ingest_function_name}"
  retention_in_days = 14
}

resource "aws_iam_role" "ingest" {
  name               = "${local.name}-ingest"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "ingest" {
  statement {
    sid       = "WriteOwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.ingest.arn}:*"]
  }

  # Receive, delete, read attributes and change visibility: the event source
  # mapping, on the function's behalf. Send: the next page of a run.
  statement {
    sid = "ConsumeAndChainIngestQueue"
    actions = [
      "sqs:ChangeMessageVisibility",
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
      "sqs:ReceiveMessage",
      "sqs:SendMessage",
    ]
    resources = [aws_sqs_queue.ingest.arn]
  }

  # The change detection sweep sends one message per significant change.
  statement {
    sid       = "SendToExplainQueue"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.explain.arn]
  }
}

resource "aws_iam_role_policy" "ingest" {
  name   = "ingest"
  role   = aws_iam_role.ingest.id
  policy = data.aws_iam_policy_document.ingest.json
}

resource "aws_lambda_function" "ingest" {
  function_name = local.ingest_function_name
  role          = aws_iam_role.ingest.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  timeout       = local.ingest_timeout_seconds
  memory_size   = 1024 # a full page is ~18 MB of JSON

  image_config {
    command = ["trialradar.handlers.ingest.handler"]
  }

  logging_config {
    log_format            = "JSON"
    log_group             = aws_cloudwatch_log_group.ingest.name
    application_log_level = var.log_level
    system_log_level      = "INFO"
  }

  environment {
    variables = {
      TRIALRADAR_ENVIRONMENT              = var.environment
      TRIALRADAR_DATABASE_URL             = var.database_url
      TRIALRADAR_INGEST_MAX_RECEIVE_COUNT = tostring(local.ingest_max_receive_count)
      TRIALRADAR_INGEST_QUEUE_URL         = aws_sqs_queue.ingest.url
      TRIALRADAR_EXPLAIN_QUEUE_URL        = aws_sqs_queue.explain.url
      TRIALRADAR_CATALOG_AUTO_START       = tostring(var.catalog_auto_start)
    }
  }

  depends_on = [aws_cloudwatch_log_group.ingest, aws_iam_role_policy.ingest]
}

# One message per invocation. ReportBatchItemFailures is mandatory: without it
# AWS ignores the handler's batchItemFailures, treats the batch as a success
# and deletes a failed message. Two invocations at most (the AWS minimum)
# keep the load on ClinicalTrials.gov low; Floci runs them one at a time.
resource "aws_lambda_event_source_mapping" "ingest" {
  event_source_arn        = aws_sqs_queue.ingest.arn
  function_name           = aws_lambda_function.ingest.arn
  batch_size              = 1
  function_response_types = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = 2
  }

  depends_on = [aws_iam_role_policy.ingest]
}

# The ingest Lambda sends the next page to the queue that triggers it: by
# design a loop, bounded by the app's page limits per run kind. Without Allow,
# AWS stops it after ~16 rounds as a suspected recursion.
resource "aws_lambda_function_recursion_config" "ingest" {
  function_name  = aws_lambda_function.ingest.function_name
  recursive_loop = "Allow"
}

# --- Daily plan: EventBridge Scheduler sends {"kind": "plan_daily"} to the
# --- queue. plan_daily is idempotent, so a Scheduler retry is harmless.
# --- Disabled locally (var.daily_plan_enabled); make plan sends the same message.

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.name}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

# Floci does not check this permission (verified): the integration tests read
# the policy back through the IAM API instead.
data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "SendPlanToIngestQueue"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.ingest.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "scheduler"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "daily_plan" {
  name                         = "${local.name}-daily-plan"
  state                        = var.daily_plan_enabled ? "ENABLED" : "DISABLED"
  schedule_expression          = "cron(0 6 * * ? *)"
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sqs_queue.ingest.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ kind = "plan_daily" })
  }
}
