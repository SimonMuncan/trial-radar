# User authentication. The pool owns user identities and emails; the API keeps
# only a users row keyed by the token's sub (docs/architecture.md, Authentication).

resource "aws_cognito_user_pool" "users" {
  name                     = "${local.name}-users"
  username_attributes      = ["email"]
  auto_verified_attributes = ["email"]
  deletion_protection      = local.emulated ? "INACTIVE" : "ACTIVE"

  # Immutable after creation: Simon@x.com and simon@x.com are the same user.
  username_configuration {
    case_sensitive = false
  }

  password_policy {
    minimum_length    = 12
    require_lowercase = true
    require_uppercase = true
    require_numbers   = true
    require_symbols   = false
  }

  account_recovery_setting {
    recovery_mechanism {
      name     = "verified_email"
      priority = 1
    }
  }
}

# Public client (no secret): the API proxies sign-up and login, and a future
# frontend could use the same client directly.
resource "aws_cognito_user_pool_client" "api" {
  name            = "${local.name}-api"
  user_pool_id    = aws_cognito_user_pool.users.id
  generate_secret = false

  explicit_auth_flows = [
    "ALLOW_USER_PASSWORD_AUTH",
    "ALLOW_REFRESH_TOKEN_AUTH",
  ]

  prevent_user_existence_errors = "ENABLED"
  enable_token_revocation       = true

  access_token_validity  = 60
  id_token_validity      = 60
  refresh_token_validity = 30

  token_validity_units {
    access_token  = "minutes"
    id_token      = "minutes"
    refresh_token = "days"
  }
}

resource "aws_cognito_user_group" "admin" {
  name         = "admin"
  user_pool_id = aws_cognito_user_pool.users.id
  description  = "May run privileged operations such as triggering ingestion manually."
}

locals {
  # Floci issues tokens with iss = <endpoint>/<poolId>; AWS uses the regional host.
  cognito_issuer = (
    local.emulated
    ? "${var.aws_endpoint}/${aws_cognito_user_pool.users.id}"
    : "https://cognito-idp.${var.region}.amazonaws.com/${aws_cognito_user_pool.users.id}"
  )
}
