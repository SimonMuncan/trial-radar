terraform {
  required_version = ">= 1.8.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0" # major version exercised by Floci's OpenTofu compatibility suite
    }
  }

  # Local runs keep state in infra/terraform.tfstate (git-ignored).
  # Real AWS environments should use a remote backend (S3 + locking).
}
