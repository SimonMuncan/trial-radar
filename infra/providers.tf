locals {
  emulated = var.aws_endpoint != null
}

provider "aws" {
  region = var.region

  # Emulator settings apply only when aws_endpoint is set; real AWS uses the
  # standard credential chain (profile, SSO, or IAM role in CI).
  access_key                  = local.emulated ? "test" : null
  secret_key                  = local.emulated ? "test" : null
  skip_credentials_validation = local.emulated
  skip_metadata_api_check     = local.emulated
  skip_requesting_account_id  = local.emulated
  s3_use_path_style           = local.emulated

  # Every service used in this configuration must be listed here.
  dynamic "endpoints" {
    for_each = local.emulated ? [var.aws_endpoint] : []
    content {
      apigatewayv2   = endpoints.value
      cognitoidp     = endpoints.value
      iam            = endpoints.value
      lambda         = endpoints.value
      logs           = endpoints.value
      s3             = endpoints.value
      scheduler      = endpoints.value
      secretsmanager = endpoints.value
      ses            = endpoints.value
      sqs            = endpoints.value
      sts            = endpoints.value
    }
  }
}
