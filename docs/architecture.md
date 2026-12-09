# TrialRadar: Architecture

Status: agreed baseline, 2026-12-08. Items marked *open* are still to be confirmed.

## Summary

TrialRadar is an event-driven serverless system on AWS with three Lambda
functions built from one container image: **ingest** pulls trial data on a
schedule and versions it, **summary** turns each new trial version into an AI
summary and a vector embedding, and **api** serves an authenticated FastAPI
application with an AI agent. The three functions never call each other
directly; they communicate through an SQS queue and share one PostgreSQL
database. A fourth function from the same image, **migrate**, applies database
migrations during deployment.

Inside the code, the design is a pragmatic hexagonal (ports and adapters)
architecture: business logic depends on interfaces, and every AWS or external
service sits behind an adapter that can be swapped for a local or fake
implementation.

## System Overview

```mermaid
flowchart LR
    user([User])
    ctgov[(ClinicalTrials.gov API)]

    subgraph aws [AWS]
        direction LR
        subgraph triggers [Triggers]
            direction TB
            sched[EventBridge<br/>Scheduler]
            apigw[API Gateway<br/>HTTP API]
        end

        subgraph compute [Lambda functions, one image]
            direction TB
            ingest[ingest]
            sqs[[SQS summary queue<br/>+ DLQ]]
            summary[summary]
            api[api<br/>FastAPI + agent]
        end

        subgraph data [Data and AI services]
            direction TB
            pg[(PostgreSQL<br/>source of truth)]
            vectors[(S3 Vectors)]
            bedrock[Bedrock<br/>LLM + embeddings]
            cognito[Cognito<br/>user pool]
        end
    end

    ctgov -->|changed trials| ingest
    sched -->|daily| ingest
    ingest -->|nct_id + version| sqs
    sqs --> summary
    user -->|HTTPS + Bearer token| apigw
    apigw --> api

    ingest -->|trial versions| pg
    summary --> pg
    summary --> bedrock
    summary --> vectors
    api --> pg
    api --> vectors
    api --> bedrock
    api --> cognito
```

## Architecture Style

**System level: event-driven serverless.** Each function is triggered by an
event: a schedule (ingest), a queue message (summary), or an HTTP request
(api). Long-running work never happens in the request path.

**Code level: hexagonal, kept lightweight.**

- **Domain** (`domain/`): pure rules such as content hashing and version
  diffing. No I/O, no AWS, no framework.
- **Services** (`ingest/`, `summary/`, `agent/`): application flows. They
  depend only on ports (interfaces).
- **Ports** (`clients/ports.py`): `TrialSource`, `LLMProvider`, `Embedder`,
  `VectorStore`, `IdentityProvider`.
- **Driven adapters** (`clients/`, `db/`): ClinicalTrials.gov, Bedrock, Ollama,
  S3 Vectors, Cognito, PostgreSQL.
- **Driving adapters** (`api/`, `handlers/`): FastAPI routers and Lambda
  handlers. They translate an incoming request or event into a service call
  and contain no business logic.

Full Clean Architecture or DDD tactical patterns are deliberately not used;
for a three-week project they add ceremony without benefit.

## Components

### Ingestion (`ingest`)

Triggered daily by EventBridge Scheduler. Fetches trials for one therapeutic
area that changed since the last successful run, normalizes them, and stores a
new version of a trial only when its content hash changes. For every new
version it sends `{nct_id, version}` to the summary queue.

On each run it also re-enqueues versions that still have no summary. This
reconciliation step makes the database write and the queue send safe without a
transactional outbox: a lost message is recovered on the next run.

### AI processing (`summary`)

Consumes the summary queue in batches and reports partial batch failures, so
one bad message does not retry the whole batch. For each message it reads the
exact trial version from PostgreSQL, generates a summary, embeds it, writes the
vector to S3 Vectors under the key `{nct_id}#v{version}`, deletes the vector of
the previous version, and stores the summary in PostgreSQL. The index therefore
always holds current data only, while PostgreSQL keeps the full history.

### Serving (`api`)

FastAPI application wrapped by Mangum for Lambda, behind an API Gateway HTTP
API. It exposes thin `/auth/*` endpoints over Cognito, trial endpoints, and the
agent endpoint. Every endpoint except health checks requires a valid Cognito
access token.

The agent runs a tool-use loop through Bedrock Converse with three tools:
`search_trials` (semantic search with metadata filters), `get_trial` (one trial
version from PostgreSQL), and `list_versions` (what changed between
snapshots). It has a hard budget of 25 seconds and at most 4 tool calls, and
every answer must cite NCT IDs. The agent is a plain function independent of
FastAPI, so it can move to an asynchronous worker without a rewrite.

### Authentication

- Cognito user pool and a public app client (no secret) with
  `ALLOW_USER_PASSWORD_AUTH` and `ALLOW_REFRESH_TOKEN_AUTH`.
- The API proxies sign-up, confirmation, login and refresh to Cognito so the
  whole flow is testable from the API docs UI. A future frontend would talk to
  Cognito directly; the backend would not change.
- FastAPI validates every access token itself: signature via the pool's JWKS
  (keys cached), `iss`, `exp` (30 s leeway for clock skew),
  `token_use == "access"` and `client_id`. Cognito access tokens carry no `aud`
  claim. Only RS256 is accepted. A bad token is a 401; an unreachable JWKS is a
  503, so an outage is never reported to clients as an invalid token.
- The JWKS URL defaults to `{issuer}/.well-known/jwks.json` and can be set
  separately (`TRIALRADAR_COGNITO_JWKS_URL`). Locally this is required: Floci
  issues tokens with `iss = http://floci:4566/{poolId}`, and the host `floci`
  only resolves inside the Docker network, so `make dev` fetches the keys through
  `localhost:4566`. `make infra` writes these settings to `.env.local`.
- A user row keyed by `cognito_sub` is created just in time on the first
  authenticated request (`current_user` dependency; committed before the
  endpoint runs). The email is not stored: Cognito owns it, and access tokens do
  not carry it. Each authenticated request costs one indexed SELECT.
- `GET /auth/me` returns the caller (`id`, `sub`, `groups`, `is_admin`). The API
  docs offer **Authorize** (HTTP Bearer) for protected endpoints.
- The app factory builds the token validator and the Cognito adapter, so missing
  settings stop `make dev` at startup and fail the Lambda at init (Mangum runs
  with lifespan off, so a startup hook would not run there).
- Members of the Cognito group `admin` (claim `cognito:groups`) may run
  privileged operations such as triggering ingestion manually (`require_admin`
  dependency, 403 otherwise). Locally: `make admin EMAIL=...`; the group takes
  effect with the next login.
- Locally, `TRIALRADAR_COGNITO_AUTO_CONFIRM=true` makes sign-up confirm the user
  with `AdminConfirmSignUp`, since no email is sent. `/auth/confirm` always
  requires a code; there is no code-less confirmation path. On AWS the flag is
  off, and the API Lambda's IAM role is **not** granted
  `cognito-idp:AdminConfirmSignUp`, so a misconfigured flag fails closed
  (sign-up errors) instead of skipping email verification.
- Usernames (emails) are case-insensitive: the pool sets
  `username_configuration.case_sensitive = false`, which cannot be changed after
  the pool is created. Floci ignores this setting (it does not store it and
  treats usernames as case-sensitive), so the API also trims and lowercases
  every email before calling Cognito. Local and AWS then behave the same.
- `POST /auth/signup` returns 409 for an existing email, which reveals whether
  an account exists. Login answers 403 for an unconfirmed account, which
  reveals the same. Both are accepted for this project; other login errors stay
  generic (`prevent_user_existence_errors` on the app client).
- Sign-up checks the password against the pool's policy before calling Cognito
  and answers 422 with exactly the missing requirements. The rules are mirrored
  in `auth/passwords.py`; an integration test fails if they drift from the pool.
  Login does not apply the policy, so a stricter policy never locks out
  existing users. Cognito remains the final check.
- Cognito calls use short timeouts (3 s connect, 5 s read, 3 attempts) to stay
  inside the 30 s API Gateway limit. An unreachable Cognito is a 503, like an
  unreachable JWKS.
- `auth/` holds framework-free token validation only. The `/auth/*` routes live
  in `api/routers/auth.py` and the FastAPI dependencies (`current_user`,
  `require_admin`) in `api/deps.py`.

#### Gateway authorizer (`infra/apigw.tf`)

Token checks run in two layers:

- An API Gateway HTTP API **JWT authorizer** (issuer = Cognito issuer,
  audience = app client ID; for access tokens HTTP API checks `client_id`)
  rejects missing or invalid tokens before the Lambda runs. The `$default`
  route also requires the scope `aws.cognito.signin.user.admin`, which only
  access tokens carry, so ID tokens are rejected at the gateway (403).
- FastAPI still validates every token itself, so local development, tests and
  any invocation that bypasses the gateway behave the same. FastAPI also owns
  authorization (the `admin` group, user rows). The application never trusts
  `requestContext` claims alone.

Routes: explicit public routes without the authorizer for `POST /auth/signup`,
`/auth/confirm`, `/auth/login`, `/auth/refresh` and `GET /health`, `/docs`,
`/openapi.json`. Everything else goes through `$default` with the JWT
authorizer.

Locally (verified on Floci 2.6.0): the JWT authorizer only fetches keys from a
private issuer over HTTPS, or over HTTP with a literal IP address. Floci
therefore runs with `FLOCI_TLS_ENABLED=true` and
`FLOCI_SECURITY_ALLOW_PRIVATE_JWT_TARGETS=true`; tokens then carry the issuer
`https://floci:4566/{poolId}`. Plain HTTP keeps working on the same port, so
boto3, OpenTofu and the host-side JWKS fetch (`http://localhost:4566`) are
unchanged. Without the scope requirement the authorizer would accept ID tokens
too (their `aud` is the client ID), on Floci as on AWS; FastAPI rejects them
either way.

Who answered is visible in the body: gateway rejections are
`{"message": "Unauthorized"}` (401) or `{"message": "Forbidden"}` (403);
FastAPI always answers `{"detail": ...}`. The integration tests use this to
prove a rejected request never reached the Lambda.

## Data Flows

### Ingestion and versioning

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant I as ingest Lambda
    participant C as ClinicalTrials.gov
    participant P as PostgreSQL
    participant Q as SQS
    participant W as summary Lambda
    participant V as S3 Vectors

    S->>I: daily trigger
    I->>P: read last successful sync_run
    I->>C: fetch trials updated since then
    loop each trial
        I->>I: normalize, compute content_hash
        alt hash changed or new trial
            I->>P: insert trial_version (version + 1)
            I->>Q: send {nct_id, version}
        end
    end
    I->>P: re-enqueue versions without summary (reconciliation)
    I->>P: mark sync_run finished
    Q->>W: batch of messages
    W->>P: read trial_version
    W->>W: summarize + embed (Bedrock)
    W->>V: put vector nct_id#vN, delete nct_id#vN-1
    W->>P: store summary for version N
```

### Query

```mermaid
sequenceDiagram
    participant U as User
    participant G as API Gateway
    participant A as api Lambda
    participant B as Bedrock
    participant V as S3 Vectors
    participant P as PostgreSQL

    U->>G: POST /ask (Bearer token)
    G->>A: invoke
    A->>A: validate token (JWKS)
    A->>B: Converse with tools
    B-->>A: tool call: search_trials
    A->>V: query vectors + metadata filter
    A->>P: load matching trial versions
    A->>B: tool results
    B-->>A: final answer with NCT IDs
    A-->>U: answer + cited trials
```

## Data Model

PostgreSQL is the source of truth; vectors are derived and can be rebuilt.

The schema is managed by Alembic; see Database Migrations.

- `users`: `id`, `cognito_sub` (unique), `created_at` (no email; Cognito owns it)
- `trials`: `nct_id` (PK), `current_version`, `first_seen_at`
- `trial_versions`: `nct_id`, `version`, `content_hash`, `data` (normalized
  JSON), `fetched_at`, `sync_run_id`
- `trial_summaries`: `nct_id`, `version`, `summary`, `model_id`, `created_at`
- `sync_runs`: `id`, `since_date`, `started_at`, `finished_at`, `status`,
  `fetched`, `new_versions`

S3 Vectors index: key `{nct_id}#v{version}`; filterable metadata `phase`,
`status`, `conditions`, `countries`; non-filterable metadata `summary`.

## Database Migrations

- Alembic scripts live inside the package (`src/trialradar/migrations/`), and
  Alembic is configured in code (`trialradar.db.migrate`, script location
  `trialradar:migrations`). There is no `alembic.ini`, so the Lambda image ships
  the migrations automatically.
- Locally: `make migrate` applies them; `make migration MSG="..."` generates a
  revision from model changes. An integration test fails when models and
  migrations drift apart.
- Deployed: the migrate Lambda from the same image,
  `trialradar.handlers.migrate.handler`, runs `alembic upgrade head` and returns
  the head revision (`make migrate-lambda`). The deploy flow invokes it
  explicitly **before** the new API version goes live. Reserved concurrency 1,
  so two migrations never run at once. The handler is synchronous because
  Alembic's environment runs its own event loop.
- Migrations must be backward compatible (expand/contract): the running API
  version keeps working against the migrated schema. A breaking change is split
  into an expand migration (add the new shape), a deploy that uses it, and a
  later contract migration (remove the old shape).

## Deployment

`make infra` deploys everything from one OpenTofu configuration
(`envs/local.tfvars` locally):

1. `make image` builds the image and tags it by content ID
   (`trialradar-app:<id>`), written to the git-ignored
   `infra/image.auto.tfvars`. The Dockerfile's base images are pinned by digest
   and the build has no provenance attestation, so the ID changes only when the
   code or dependencies change, and OpenTofu updates the Lambdas only then.
2. OpenTofu applies Cognito, the Lambdas (`infra/lambda.tf`) and the HTTP API
   (`infra/apigw.tf`), and writes `.env.local` including `API_URL`.
3. `make migrate-lambda` runs the migrations through the migrate Lambda.

Functions (same image, different `image_config.command`):

| Function | Handler | Timeout | Concurrency | Role permissions |
|---|---|---|---|---|
| `api` | `handlers.api.handler` | 29 s (gateway limit 30 s) | unreserved | own log group; `cognito-idp:AdminConfirmSignUp` on the pool only when `cognito_auto_confirm` (local) |
| `migrate` | `handlers.migrate.handler` | 300 s | reserved 1 | own log group |

`SignUp`, `ConfirmSignUp` and `InitiateAuth` are public Cognito operations that
IAM does not govern, so the api role needs no permission for them (verified on
Floci with enforcement on). Settings reach the Lambdas as `TRIALRADAR_*`
environment variables from OpenTofu; `database_url` is a sensitive variable.

## Code Structure

```
src/trialradar/
├── config.py        settings from environment (pydantic-settings)
├── handlers/        Lambda entry points: api, ingest, summary
├── api/             FastAPI app, routers (incl. /auth) and dependencies
├── auth/            access token validation (framework-free)
├── ingest/          ingestion service
├── summary/         summary service
├── agent/           agent loop and tools
├── domain/          pure logic (hashing, versioning)
├── clients/         ports and adapters for external services
├── db/              SQLAlchemy models, session, repositories, Alembic config
└── migrations/      Alembic environment and revision scripts
```

All Lambda functions use the same image and differ only in the handler
command: `trialradar.handlers.api.handler`,
`trialradar.handlers.ingest.handler`, `trialradar.handlers.summary.handler`,
and `trialradar.handlers.migrate.handler`.

Layer rules, enforced by import-linter in CI:

- `ingest` and `summary` must not import each other; they meet only through
  the queue message and the database.
- `domain` imports nothing from the rest of the package.
- Only `handlers` and `api` may import FastAPI or Lambda-specific code;
  `auth` stays framework-free.

## Local Development vs AWS

Application code is identical in both; only configuration differs.
`AWS_ENDPOINT_URL` points boto3 at Floci locally and is unset on AWS.

| Concern | Local | AWS |
|---|---|---|
| AWS services | Floci emulator | AWS |
| API | `uvicorn` with reload (`make dev`), and Lambda + HTTP API on Floci (`API_URL`) | Lambda + HTTP API |
| Gateway URL | `http://{apiId}.execute-api.localhost.floci.io:4566` | `https://{apiId}.execute-api.{region}.amazonaws.com` |
| Lambda image | local tag `trialradar-app:<content id>` | ECR image URI |
| Database | PostgreSQL in Docker Compose | RDS for PostgreSQL (with RDS Proxy) |
| LLM | Ollama behind Floci's Bedrock Converse proxy | Bedrock Converse |
| Embeddings | Ollama `nomic-embed-text` (768 dims), called directly | Bedrock Titan Text Embeddings v2 (1024 dims) |
| Cognito issuer | `https://floci:4566/{poolId}` (Floci TLS on; verified) | `https://cognito-idp.{region}.amazonaws.com/{poolId}` |
| JWKS URL | `http://localhost:4566/{poolId}/.well-known/jwks.json` (`.env.local`) | derived from the issuer |
| Email confirmation | auto-confirm at sign-up (`AdminConfirmSignUp`) | Cognito email code |
| Infrastructure | OpenTofu with `envs/local.tfvars` | Same configuration, real endpoints |

## Key Decisions

1. **All compute on Lambda.** One deployment model for API and workers.
   Workers get up to 15 minutes; only the API is bound by the gateway timeout.
2. **API Gateway HTTP API.** Simpler and cheaper than REST API. Its integration
   timeout is fixed at 30 seconds; REST API remains the fallback if a longer
   synchronous timeout or response streaming is needed.
3. **Mangum as the ASGI adapter.** Pure Python, no layer or extension, works the
   same locally and on AWS.
4. **One container image, all functions.** One build and one deploy; shared
   code needs no separate packaging.
5. **S3 Vectors for embeddings.** Chosen to learn a vector store beyond pgvector.
   Accepted cost: two-step retrieval (vectors, then PostgreSQL) instead of a
   single SQL query.
6. **Versioned snapshots with content hashes.** Only changed trials are
   reprocessed; derived data is tied to a version.
7. **Reconciliation instead of a transactional outbox.** Simpler, and lost
   messages recover on the next run.
8. **Cognito with token validation in FastAPI.** Validation does not depend on
   the gateway, so local runs and tests behave like production. A gateway JWT
   authorizer is the outer layer (`infra/apigw.tf`).
9. **Agent with a time and tool budget.** Keeps requests under the gateway
   timeout; an asynchronous job endpoint is the fallback.
10. **OpenTofu and Floci.** Infrastructure as code that targets both the local
    emulator and AWS.
11. **Async I/O throughout.** SQLAlchemy with asyncpg, async ports and services.
    The gain on Lambda comes from concurrency inside one invocation: ingestion
    fetches pages concurrently, the summary worker processes a batch
    concurrently (bounded), and the agent can run independent tool calls in
    parallel. boto3 is synchronous, so AWS adapters wrap it in
    `asyncio.to_thread`.

## Known Limits and Risks

- **Gateway timeout.** HTTP API cuts requests at 30 seconds. Local Ollama on CPU
  is slow, so agent timing is measured on Bedrock, not locally.
- **Filtered vector queries** may return fewer than top K results when few
  vectors match the filter.
- **S3 Vectors writes** are batched (up to 500 vectors per call).
- **Embedding dimensions differ** between local and AWS models, so the index
  dimension is a per-environment variable.
- **Local gateway URL needs DNS.** `*.localhost.floci.io` is public DNS that
  resolves to `127.0.0.1`; without internet access the name does not resolve.
  `make dev` and direct Lambda invokes work offline.
- **Floci differs from AWS.** Bedrock `InvokeModel` is always a stub, so local
  embeddings go to Ollama directly. IAM enforcement is on
  (`FLOCI_SERVICES_IAM_ENFORCEMENT_ENABLED=true`): Lambda role credentials are
  checked against their policies, down to resource ARNs, so a missing
  permission fails locally. The host's `test`/`test` keys keep full access.
- **Event loops on Lambda.** Worker handlers call `asyncio.run` per invocation,
  and asyncpg connections are bound to the loop that opened them. On Lambda the
  engine uses `NullPool` so no connection outlives its loop; RDS Proxy keeps
  connection setup cheap in production.
- **Data quality.** Trial records are partly free text with missing fields;
  normalization flags incomplete records instead of dropping them.

## Open Questions

- *Open:* agent versus a fixed retrieval flow, to confirm with the mentor.
- *Open:* which therapeutic area to ingest.
- *Open:* whether to embed only summaries or also eligibility criteria.
- *Open:* AWS account for a final deployment (sandbox) and RDS sizing.
- *Open:* source of `TRIALRADAR_DATABASE_URL` on AWS (Secrets Manager or RDS
  IAM auth). Locally it is a plain environment variable from OpenTofu; the
  Lambda reads the same variable name in both environments.
