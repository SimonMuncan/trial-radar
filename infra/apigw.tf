# HTTP API in front of the api Lambda (docs/architecture.md, Gateway authorizer).
#
# Two layers of token checks: the JWT authorizer below rejects missing or invalid
# tokens before the Lambda runs; FastAPI still validates every token itself and
# owns authorization (admin group, users rows).

resource "aws_apigatewayv2_api" "http" {
  name          = "${local.name}-http"
  protocol_type = "HTTP"
}

resource "aws_apigatewayv2_integration" "api" {
  api_id                 = aws_apigatewayv2_api.http.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.api.invoke_arn
  payload_format_version = "2.0"
}

resource "aws_apigatewayv2_authorizer" "cognito" {
  api_id           = aws_apigatewayv2_api.http.id
  name             = "cognito"
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]

  jwt_configuration {
    issuer = local.cognito_issuer
    # For access tokens (no aud claim) HTTP API checks client_id against this.
    audience = [aws_cognito_user_pool_client.api.id]
  }
}

locals {
  # Reachable without a token: how a caller gets one, plus health and API docs.
  public_routes = [
    "POST /auth/signup",
    "POST /auth/confirm",
    "POST /auth/login",
    "POST /auth/refresh",
    "GET /health",
    "GET /docs",
    "GET /openapi.json",
  ]
}

resource "aws_apigatewayv2_route" "public" {
  for_each = toset(local.public_routes)

  api_id    = aws_apigatewayv2_api.http.id
  route_key = each.value
  target    = "integrations/${aws_apigatewayv2_integration.api.id}"
}

# Everything else needs a valid access token. The scope rejects ID tokens at the
# gateway: only access tokens carry it (verified on Floci: ID token -> 403).
resource "aws_apigatewayv2_route" "protected" {
  api_id               = aws_apigatewayv2_api.http.id
  route_key            = "$default"
  target               = "integrations/${aws_apigatewayv2_integration.api.id}"
  authorization_type   = "JWT"
  authorizer_id        = aws_apigatewayv2_authorizer.cognito.id
  authorization_scopes = ["aws.cognito.signin.user.admin"]
}

resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.http.id
  name        = "$default"
  auto_deploy = true
}

# Lets API Gateway invoke the function. Floci does not check it; AWS does.
resource "aws_lambda_permission" "apigw" {
  statement_id  = "AllowHttpApiInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.api.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.http.execution_arn}/*/*"
}

locals {
  # Floci serves each HTTP API at http://<apiId>.execute-api.localhost.floci.io:<port>
  # (public DNS resolving to 127.0.0.1). On AWS the API's own endpoint.
  api_url = (
    var.host_aws_endpoint != null
    ? replace(var.host_aws_endpoint, "://localhost", "://${aws_apigatewayv2_api.http.id}.execute-api.localhost.floci.io")
    : aws_apigatewayv2_api.http.api_endpoint
  )
}
