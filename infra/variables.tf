variable "project" {
  description = "Short project prefix used in resource names."
  type        = string
  default     = "trialradar"
}

variable "environment" {
  description = "Deployment environment name (local, dev, prod)."
  type        = string
}

variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-central-1"
}

variable "aws_endpoint" {
  description = "Custom AWS endpoint (e.g. Floci). Leave null to target real AWS."
  type        = string
  default     = null
}

variable "emulated_issuer_base" {
  description = "Base of the Cognito issuer on the emulator (Floci with TLS: https://floci:4566). Ignored on AWS."
  type        = string
  default     = null
}

variable "host_aws_endpoint" {
  description = "Emulator endpoint as seen from the host (e.g. http://localhost:4566). Used only to write .env.local for the API run with `make dev`."
  type        = string
  default     = null
}

variable "image_uri" {
  description = "Lambda container image. Locally a content-ID tag written by `make image` (infra/image.auto.tfvars); on AWS an ECR image URI."
  type        = string
}

variable "database_url" {
  description = "PostgreSQL URL for the Lambdas (TRIALRADAR_DATABASE_URL). Locally the Compose database; on AWS its source is still open (docs/architecture.md)."
  type        = string
  sensitive   = true
}

variable "cognito_auto_confirm" {
  description = "Confirm sign-ups without an emailed code. Local only: also grants the api role cognito-idp:AdminConfirmSignUp."
  type        = bool
  default     = false
}

variable "catalog_auto_start" {
  description = "Let the daily plan start the weekly catalog run when due (TRIALRADAR_CATALOG_AUTO_START). Off locally: start one by hand (make catalog)."
  type        = bool
  default     = true
}

variable "daily_plan_enabled" {
  description = "Whether EventBridge Scheduler sends the daily plan at 06:00 UTC. Off locally: a real plan would start runs on the development database while tests use it; run make plan instead."
  type        = bool
  default     = true
}

variable "log_level" {
  description = "Application log level of the Lambdas (JSON logs; docs/architecture.md, Logging)."
  type        = string
  default     = "INFO"

  validation {
    condition     = contains(["TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"], var.log_level)
    error_message = "log_level must be one of TRACE, DEBUG, INFO, WARN, ERROR, FATAL."
  }
}
