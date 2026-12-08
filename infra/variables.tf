variable "project" {
  description = "Short project prefix used in resource names."
  type        = string
  default     = "pyaws"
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
