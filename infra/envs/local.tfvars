environment          = "local"
aws_endpoint         = "http://floci:4566"
emulated_issuer_base = "https://floci:4566"
host_aws_endpoint    = "http://localhost:4566"
cognito_auto_confirm = true

# Local Compose database, reached by name from the Lambda containers.
database_url = "postgresql+asyncpg://app:app@postgres:5432/app"
