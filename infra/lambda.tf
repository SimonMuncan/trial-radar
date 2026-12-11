# The api and migrate Lambdas, from one container image (var.image_uri).
# Each function has its own role with only what it needs (least privilege).

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

locals {
  api_function_name     = "${local.name}-api"
  migrate_function_name = "${local.name}-migrate"

  # Settings the app reads (src/trialradar/config.py). Same names on AWS; only
  # the database URL's source changes later (docs/architecture.md, Open Questions).
  api_environment = merge(
    {
      TRIALRADAR_ENVIRONMENT          = var.environment
      TRIALRADAR_DATABASE_URL         = var.database_url
      TRIALRADAR_COGNITO_USER_POOL_ID = aws_cognito_user_pool.users.id
      TRIALRADAR_COGNITO_CLIENT_ID    = aws_cognito_user_pool_client.api.id
      TRIALRADAR_COGNITO_ISSUER       = local.cognito_issuer
      TRIALRADAR_COGNITO_AUTO_CONFIRM = tostring(var.cognito_auto_confirm)
      # A follow that gives a topic its first follower sends its first load's page 0.
      TRIALRADAR_INGEST_QUEUE_URL = aws_sqs_queue.ingest.url
    },
    # Floci's HTTPS certificate is self-signed; inside the network the keys are
    # fetched over plain HTTP. On AWS the URL is derived from the issuer.
    local.emulated ? {
      TRIALRADAR_COGNITO_JWKS_URL = "${var.aws_endpoint}/${aws_cognito_user_pool.users.id}/.well-known/jwks.json"
    } : {},
  )
}

# --- Log groups: created here so their retention is managed and the roles can
# --- be scoped to exactly these groups.

resource "aws_cloudwatch_log_group" "api" {
  name              = "/aws/lambda/${local.api_function_name}"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "migrate" {
  name              = "/aws/lambda/${local.migrate_function_name}"
  retention_in_days = 14
}

# --- api role: its own logs; sending to the ingest queue (first loads started
# --- by follows); AdminConfirmSignUp only when auto-confirm is on.
# --- SignUp, ConfirmSignUp and InitiateAuth are public Cognito operations that
# --- IAM does not govern (verified on Floci with enforcement on, as on AWS).

resource "aws_iam_role" "api" {
  name               = "${local.name}-api"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "api" {
  statement {
    sid       = "WriteOwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.api.arn}:*"]
  }

  statement {
    sid       = "StartFirstLoads"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.ingest.arn]
  }

  # Local only. On AWS var.cognito_auto_confirm is false, so the role lacks this
  # permission and a misconfigured app flag fails closed (docs/architecture.md).
  dynamic "statement" {
    for_each = var.cognito_auto_confirm ? [1] : []
    content {
      sid       = "AutoConfirmLocalSignUps"
      actions   = ["cognito-idp:AdminConfirmSignUp"]
      resources = [aws_cognito_user_pool.users.arn]
    }
  }
}

resource "aws_iam_role_policy" "api" {
  name   = "api"
  role   = aws_iam_role.api.id
  policy = data.aws_iam_policy_document.api.json
}

# --- migrate role: its own logs only. The database is reached over the network.

resource "aws_iam_role" "migrate" {
  name               = "${local.name}-migrate"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "migrate" {
  statement {
    sid       = "WriteOwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.migrate.arn}:*"]
  }
}

resource "aws_iam_role_policy" "migrate" {
  name   = "migrate"
  role   = aws_iam_role.migrate.id
  policy = data.aws_iam_policy_document.migrate.json
}

# --- Functions

resource "aws_lambda_function" "api" {
  function_name = local.api_function_name
  role          = aws_iam_role.api.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  timeout       = 29 # API Gateway HTTP API cuts requests at 30 s
  memory_size   = 512

  image_config {
    command = ["trialradar.handlers.api.handler"]
  }

  logging_config {
    log_format            = "JSON"
    log_group             = aws_cloudwatch_log_group.api.name
    application_log_level = var.log_level
    system_log_level      = "INFO" # keeps the REPORT line: duration, memory, init
  }

  environment {
    variables = local.api_environment
  }

  depends_on = [aws_cloudwatch_log_group.api, aws_iam_role_policy.api]
}

resource "aws_lambda_function" "migrate" {
  function_name = local.migrate_function_name
  role          = aws_iam_role.migrate.arn
  package_type  = "Image"
  image_uri     = var.image_uri
  timeout       = 300
  memory_size   = 512

  # Never two migrations at once (docs/architecture.md, Database Migrations).
  reserved_concurrent_executions = 1

  image_config {
    command = ["trialradar.handlers.migrate.handler"]
  }

  logging_config {
    log_format            = "JSON"
    log_group             = aws_cloudwatch_log_group.migrate.name
    application_log_level = var.log_level
    system_log_level      = "INFO"
  }

  environment {
    variables = {
      TRIALRADAR_ENVIRONMENT  = var.environment
      TRIALRADAR_DATABASE_URL = var.database_url
    }
  }

  depends_on = [aws_cloudwatch_log_group.migrate, aws_iam_role_policy.migrate]
}
