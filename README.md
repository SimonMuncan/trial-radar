# TrialRadar

Versioned clinical trial data from ClinicalTrials.gov with AI summaries and an
authenticated query API, built on Python and AWS Lambda. AWS is emulated locally
with [Floci](https://github.com/floci-io/floci), so no AWS account is needed for
day-to-day development.

- [Task description](docs/task.md)
- [Architecture](docs/architecture.md)

## Prerequisites

- WSL2 (Ubuntu) with Docker (Docker Desktop with WSL integration, or Docker Engine in WSL)
- `make` (`sudo apt install -y make`)
- [uv](https://docs.astral.sh/uv/) (`curl -LsSf https://astral.sh/uv/install.sh | sh`)

Clone the repo **inside the WSL filesystem** (e.g. `~/code/python-aws-app`), not under
`/mnt/c`. Bind mounts and file watching are slow and unreliable across the Windows disk.

## Quick start

```bash
make install           # Python dependencies (uv sync)
make check             # lint, type checks, architecture contracts, unit tests

make up                # Floci + Postgres (Bedrock returns stub responses)
make infra             # build the image; deploy Cognito, Lambdas, API Gateway to Floci; write .env.local
make migrate           # create or upgrade the database schema (or: make migrate-lambda)
make dev               # API on http://localhost:8000/docs with reload

make test-integration  # integration tests against the local stack
make doctor            # end-to-end smoke test of the whole stack
```

`make dev` needs `.env.local` from `make infra`: the API refuses to start without
its Cognito settings.

With a real local LLM behind the Bedrock API:

```bash
make up-llm        # also starts Ollama and pulls the chat + embedding models
make doctor
```

`make help` lists every command.

## API on Lambda + API Gateway

`make infra` also deploys the API the way it runs on AWS: the image as two
Lambdas (`api`, `migrate`) behind an API Gateway HTTP API. It prints the URL and
writes it to `.env.local`:

```bash
make infra                          # ... API_URL=http://<apiId>.execute-api.localhost.floci.io:4566
make migrate-lambda                 # run migrations through the migrate Lambda
API=$(grep ^API_URL= .env.local | cut -d= -f2)
curl $API/health                    # public
curl $API/auth/me                   # 401 {"message":"Unauthorized"}: rejected by the gateway
echo "$API/docs"                    # open in a browser: the same Swagger UI, through the gateway
```

- Every route except sign-up, confirm, login, refresh, `/health`, `/docs` and
  `/openapi.json` needs an **access token**. The gateway checks it first (ID
  tokens get 403), and FastAPI checks it again.
- After a code change, `make infra` rebuilds the image; the Lambdas update only
  when the image content changed.
- The URL uses public DNS (`*.localhost.floci.io` → `127.0.0.1`), so it needs
  internet access. `make dev` works offline.

### Logs

The Lambdas log JSON, one record per line: one access line per API request
(`method`, `route`, `status`, `duration_ms`, `user_id` when authenticated), the
cause of every 5xx, and a crash as one record with its stack trace. Emails,
tokens, passwords and request bodies are never logged.

- Floci UI (`make up-ui`, http://localhost:4500) → CloudWatch Logs →
  `/aws/lambda/trialradar-local-api` (or `-migrate`).
- `make migrate-lambda` prints the migrate Lambda's log tail.
- From the terminal, the last 20 records of the api Lambda:

  ```bash
  AWS_ENDPOINT_URL=http://localhost:4566 AWS_DEFAULT_REGION=eu-central-1 \
  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test uv run --frozen python -c "
  import boto3
  for e in boto3.client('logs').filter_log_events(logGroupName='/aws/lambda/trialradar-local-api')['events'][-20:]:
      print(e['message'])"
  ```

`make dev` prints uvicorn's plain-text access log instead.

## Authentication

Users live in a Cognito user pool (on Floci locally). Every endpoint except
`/health`, `/docs` and the `/auth` sign-up and login endpoints needs a Cognito
access token.

In the API docs (`http://localhost:8000/docs`):

1. `POST /auth/signup` with an email and password. Locally the account is
   confirmed at once (no email is sent); on AWS, confirm with the emailed code
   through `POST /auth/confirm`.
2. `POST /auth/login` and copy `access_token`.
3. Click **Authorize**, paste the token, and call `GET /auth/me`.
4. When the access token expires (60 minutes), `POST /auth/refresh` with the
   `refresh_token` (valid 30 days).

Admins are members of the Cognito group `admin`:

```bash
make admin EMAIL=you@example.com   # then log in again: groups are read from the token
```

Emails are case-insensitive (`You@Example.com` and `you@example.com` are the same
user). Design details: [architecture](docs/architecture.md#authentication).

## Services

| Service  | Address                  | Purpose                                         |
|----------|--------------------------|-------------------------------------------------|
| Floci    | `http://localhost:4566`  | AWS API emulator (all AWS SDK calls go here)    |
| Postgres | `localhost:5432`         | Application database (`app` / `app` / `app`)    |
| Ollama   | `http://localhost:11434` | LLM backend for Bedrock Converse, embeddings    |
| Floci UI | `http://localhost:4500`  | Browse resources (`make up-ui`, region `eu-central-1`) |

Built-in Floci UI: `http://localhost:4566/_floci/ui` · Sent emails: `http://localhost:4566/_aws/ses`

## How the AWS switch works

Application code is identical locally and in AWS. The only difference is the endpoint:

```bash
# local (inside compose, use http://floci:4566)
AWS_ENDPOINT_URL=http://localhost:4566
AWS_ACCESS_KEY_ID=test
AWS_SECRET_ACCESS_KEY=test
AWS_DEFAULT_REGION=eu-central-1
```

boto3 reads `AWS_ENDPOINT_URL` natively. In real AWS it is simply unset and credentials
come from the IAM role. Never branch on environment in application code.

Infrastructure follows the same rule: `infra/` is a single OpenTofu configuration.
`envs/local.tfvars` sets `aws_endpoint` to Floci; a real environment leaves it unset.
OpenTofu runs in a container (`make infra`), so it does not need to be installed.

## Known differences from real AWS

Floci emulates AWS APIs and their behavior (objects are stored, events are delivered,
SQL runs), but it is not AWS. Things it will not catch:

- **IAM is enforced for Lambda roles.** `FLOCI_SERVICES_IAM_ENFORCEMENT_ENABLED=true`
  makes Floci check role policies (down to resource ARNs), so a missing permission
  fails locally with `AccessDenied`. The host's `test`/`test` keys keep full access,
  so `make infra` and the tests are unaffected.
- **TLS is on** (`FLOCI_TLS_ENABLED=true`, self-signed) so the API Gateway JWT
  authorizer accepts Floci's Cognito issuer (`https://floci:4566/<poolId>`). Plain
  `http://localhost:4566` keeps working for everything else.
- **No platform log lines.** Floci writes no `START`/`END`/`REPORT` lines, so
  Lambda durations, memory and cold starts are visible only on AWS.
- **No limits, throttling, or VPC networking.** Load and network behavior must be
  validated in a real AWS environment.
- **Bedrock `InvokeModel` is always a stub**, even with the Ollama proxy enabled. Only
  `Converse` / `ConverseStream` reach the LLM. Embeddings (Titan via `InvokeModel`)
  must go through an `Embedder` abstraction: Bedrock in AWS, Ollama locally.
  Embedding dimensions differ between models, so vector index dimensions are configuration.
- **Presigned URLs embed the endpoint host.** A URL signed inside compose points to
  `floci:4566`, which a browser cannot resolve. Sign browser-facing URLs with a client
  configured for the public endpoint (`http://localhost:4566` locally, unset in AWS).

Before production, deploy at least once to a real (sandbox) AWS account.

## Version pinning

`.env` pins every image by digest so everyone runs identical binaries. It contains no
secrets and is committed. To upgrade:

```bash
rm .env && docker compose --profile llm --profile tools pull
make up-llm && make infra && make doctor   # verify
make pin                                   # lock the new versions
```

## Why Floci

LocalStack archived its open-source Community edition on 23 March 2026; the current
image requires an account and auth token, and the free Hobby plan is restricted to
non-commercial use. Floci is MIT-licensed, needs no account, and covers the services
this project needs, including S3 Vectors and a Bedrock proxy to local LLMs. Moto
remains a good fit for fast in-process unit tests, but it does not deliver
cross-service events (e.g. S3 -> SQS), so it is not used for integration testing.
