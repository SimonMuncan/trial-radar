# TrialRadar: Architecture

Status: agreed baseline 2026-12-08; areas, change tracking and watchlists agreed
2026-12-09. Items marked *open* are still to be confirmed.

## Summary

TrialRadar tracks changes in public clinical trials from ClinicalTrials.gov and
explains what they mean. Users follow a therapeutic area (a preset set of
conditions), see an overview of its trials, ask an AI
assistant about them in their own language, and build watchlists that show only
the significant changes relevant to them, each with a short explanation.

It is an event-driven serverless system on AWS. Lambda functions built from one
container image: **ingest** loads and versions the trials of each followed area
and detects what changed, **explain** writes a short AI explanation for each
significant change and matches it to watchlists, and **api** serves an
authenticated FastAPI application with an AI assistant. The functions never call
each other directly; they communicate through SQS queues and share one
PostgreSQL database. A fourth function, **migrate**, applies database migrations
during deployment.

Inside the code, the design is a pragmatic hexagonal (ports and adapters)
architecture: business logic depends on interfaces, and every AWS or external
service sits behind an adapter that can be swapped for a local or fake
implementation.

## User Flow

1. Sign up and log in (Cognito).
2. Follow an area from a preset list.
3. The area's first load starts. As soon as it finishes the user sees the area
   overview: counts by phase, status, sponsor and country.
4. The user asks the assistant questions about the area in their own language.
5. The user describes a problem; the assistant proposes a watchlist (filters,
   intent statement, match count, examples); the user confirms or edits it.
6. From the next sync on, the watchlist feed shows significant changes to its
   trials, each with a short explanation.

**Core principle:** one pipeline per area, shared by all users. Never a pipeline
per user or per watchlist. Watchlists are a matching step at the end of the
pipeline.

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
            ingest[ingest<br/>per area]
            sqs[[SQS changes queue<br/>+ DLQ]]
            explain[explain<br/>+ match]
            api[api<br/>FastAPI + assistant]
        end

        subgraph data [Data and AI services]
            direction TB
            pg[(PostgreSQL<br/>source of truth)]
            vectors[(S3 Vectors<br/>trial cards)]
            bedrock[Bedrock<br/>LLM + embeddings]
            cognito[Cognito<br/>user pool]
        end
    end

    ctgov -->|trials of an area| ingest
    sched -->|daily| ingest
    api -->|async invoke on follow| ingest
    ingest -->|nct_id + version| sqs
    sqs --> explain
    user -->|HTTPS + Bearer token| apigw
    apigw --> api

    ingest -->|versions + changes| pg
    explain -->|explanations + feed rows| pg
    explain --> bedrock
    api --> pg
    api --> vectors
    api --> bedrock
    api --> cognito
```

Trial card embeddings are written to S3 Vectors for new and changed trials
(phase 3; where that runs is an open question).

## Architecture Style

**System level: event-driven serverless.** Each function is triggered by an
event: a schedule or a follow (ingest), a queue message (explain), or an HTTP
request (api). Long-running work never happens in the request path.

**Code level: hexagonal, kept lightweight.**

- **Domain** (`domain/`): pure rules: normalization, content hashing, version
  diffing and change classification, the trial card text, watchlist filters.
  No I/O, no AWS, no framework.
- **Services** (`ingest/`, `explain/`, `agent/`): application flows. They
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

### Areas

- An area is a preset: a slug, a name, a list of condition terms (mapped to MeSH
  where possible) and default filters (active statuses: recruiting, not yet
  recruiting, active not recruiting).
- Presets are data, not documentation: they are defined in code
  (`src/trialradar/areas/presets.py`) and written to `areas` by an idempotent
  seed (upsert by slug), so a new area is added without touching the docs. Each
  preset must stay within the sizing constraints.
- An area is `active` while at least one user follows it; only active areas are
  synced.
- Following an area that is not active triggers its first load right away
  instead of waiting for the daily run: the api Lambda invokes the ingest
  Lambda asynchronously (`InvocationType=Event`) with
  `{"area_id": ..., "kind": "first_load"}` and answers without waiting. Lambda's
  built-in retries for asynchronous invokes cover transient failures; an
  on-failure destination (an SQS queue) keeps events that still fail, so a lost
  first load is visible and can be replayed. The api role gets
  `lambda:InvokeFunction` on the ingest function only.
- A duplicate first load (two users follow at once, or a retry) is harmless:
  ingest skips an area that already has a running sync, and content hashes make
  a repeated load create nothing new.
- Unfollowing the last follower deactivates the area; its data is kept. On a
  later re-follow, sync resumes from `last_synced_at`: everything that changed
  in the gap arrives as one new version per trial, so the gap shows up as one
  aggregated diff (the source has no intermediate versions).

### Ingestion (`ingest`)

Runs per active area: daily from EventBridge Scheduler, and once on the first
follow. The first load fetches all trials that match the area's conditions and
default filters (active statuses). Later syncs fetch the area's trials updated
since its last successful sync **in any status**, and keep those that are
active or already tracked: a trial that is terminated or completed leaves the
active statuses, and a status-filtered query would never see that change. It
normalizes them, and stores a new version of a trial only when
the `content_hash` of its normalized content changes. Running it twice on the
same source data creates nothing new.

- A trial is stored once even if it belongs to several areas (`trial_areas`).
- Each new version is diffed against the previous one (domain, pure). The
  changes are stored in `trial_changes`; for every new version with at least
  one significant change, ingest sends `{nct_id, version}` to the changes queue.
- The first load does no LLM work: there is no previous version, so there are
  no changes to explain.
- Each run is a `sync_run`. Its id is the **correlation id**: it travels as an
  SQS message attribute and is logged by both ingest and explain, so one change
  can be traced end to end.
- On each run ingest also re-enqueues versions whose significant changes still
  have no explanation. This reconciliation step makes the database write and
  the queue send safe without a transactional outbox: a lost message is
  recovered on the next run.

### Change detection (domain)

- `diff_versions(prev, curr) -> list[Change]`, where `Change` has `type`,
  `field`, `before`, `after` and `significant: bool`.
- Significant types: `status`, `termination` (with `whyStopped`),
  `enrollment_target`, `locations` (countries added or removed),
  `primary_outcome`, `eligibility`, `results_posted`.
- Ignored (stored, not reported): verification and posting dates, contacts,
  pure wording changes in descriptive text.
- Unit tests cover each type, plus noise-only updates that must produce no
  significant change.

### Change explanation and matching (`explain`)

Consumes the changes queue in batches and reports partial batch failures, so
one bad message does not retry the whole batch. For each message it reads the
version's significant changes and asks the LLM for one or two sentences on what
changed and what it likely means, citing the NCT ID. It stores the explanation
on the `trial_changes` row.

Then it matches: it finds the watchlists whose filters match the changed trial
(SQL, deterministic) and records `watchlist_feed` rows with a relevance score.
Relevance is the cosine similarity between the watchlist's intent embedding and
the trial card embedding; it ranks the feed and never decides membership.

### Embeddings

Trials get an embedding of a deterministic **trial card**: title, conditions,
interventions, phase, status and brief summary, built from fields with no LLM.
The vector goes to S3 Vectors under the key `{nct_id}`, with the embedded
version in its metadata, and is overwritten on re-embedding, so the index holds
current data only, while PostgreSQL keeps the full history.

Rule (implemented in phase 3): a trial is re-embedded whenever the hash of its
trial card text changes, regardless of whether the change is significant. A
cosmetic edit to the title or brief summary therefore never leaves a stale
vector, while a new version that leaves the card unchanged (for example, new
contacts) costs no embedding call. Where the card hash is kept is decided in
phase 3. Embeddings for a whole first
load take minutes locally and cents on AWS; LLM summaries of every trial would
take tens of hours on a local CPU model, which is why they are not made.

### Serving (`api`)

FastAPI application wrapped by Mangum for Lambda, behind an API Gateway HTTP
API. Each future frontend screen maps to one endpoint:

| Endpoint | Purpose |
|---|---|
| `GET /areas` | preset areas and whether the caller follows them |
| `POST /areas/{slug}/follow`, `DELETE /areas/{slug}/follow` | follow (first load if the area is not active) or unfollow |
| `GET /areas/{slug}/overview` | trials by phase, status, sponsor and country |
| `POST /ask` | the assistant, optionally scoped to an `area` or a `watchlist` |
| `POST /watchlists/preview` | filters → match count and examples; nothing saved |
| `POST /watchlists`, `GET /watchlists` | create and list |
| `GET`, `PATCH`, `DELETE /watchlists/{id}` | one watchlist |
| `GET /watchlists/{id}/changes?since=&type=` | the feed: newest first, ranked by relevance |

Plus `/auth/*` (below) and `GET /health`. Every endpoint except sign-up,
confirmation, login, refresh, health and the API docs requires a valid Cognito
access token.

### Assistant (`agent`)

A tool-use loop through Bedrock Converse with four tools:

- `search_trials`: semantic search over trial cards with metadata filters,
  scoped to an area.
- `get_trial`: one trial version from PostgreSQL.
- `list_changes`: changes by area or watchlist, type and date range.
- `propose_watchlist`: a pydantic-validated proposal: filters restricted to
  allowed values, an intent statement, the match count and up to five example
  trials. Nothing is saved until the user confirms through the API.

The user writes in any language; the agent writes its tool queries in English
(the data's language) and answers in the user's language, so no multilingual
embedding model is needed. It has a hard budget of 25 seconds and at most 4 tool
calls, and every answer must cite NCT IDs. The agent is a plain function
independent of FastAPI, so it can move to an asynchronous worker without a
rewrite.

### Watchlists

- A watchlist belongs to a user and an area: a name, structured `filters`
  (conditions, phase, status, countries, sponsor type), a one-sentence
  `intent_text` and its embedding.
- **Membership:** structured filters only, evaluated in SQL. Deterministic and
  explainable.
- **Relevance:** cosine similarity between the intent embedding and the trial
  card embedding, used only to rank the feed.
- The feed of a new watchlist includes the matching changes detected in the
  last 30 days before it was created (window configurable), so the user sees
  value immediately and the demo does not start with an empty feed. Creating a
  watchlist backfills those feed rows; after that, the explain worker adds rows
  as changes arrive.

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
  issues tokens with `iss = https://floci:4566/{poolId}`, and the host `floci`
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

### Pipeline per area

```mermaid
flowchart LR
    sched[Scheduler daily] --> ingest
    follow[User follows a new area] --> ingest
    ingest[Ingest per area<br/>fetch, normalize, version] --> diff[Diff + classify<br/>domain, pure]
    diff -->|significant changes| q[[SQS]]
    q --> explain[Explain change<br/>LLM]
    ingest -->|new or changed trials| embed[Embed trial card<br/>no LLM]
    explain --> match[Match changes<br/>to watchlists]
    match --> feed[(Watchlist feeds)]
```

### Ingestion, change detection and explanation

```mermaid
sequenceDiagram
    participant S as Scheduler or follow (async invoke)
    participant I as ingest Lambda
    participant C as ClinicalTrials.gov
    participant P as PostgreSQL
    participant Q as SQS
    participant E as explain Lambda
    participant B as Bedrock

    S->>I: sync area
    I->>P: start sync_run (correlation id), read last_synced_at
    I->>C: fetch area trials updated since then (pages of up to 1,000)
    loop each trial
        I->>I: normalize, compute content_hash
        alt new trial or hash changed
            I->>P: insert trial_version (version + 1), link trial_areas
            I->>I: diff with previous version, classify
            I->>P: insert trial_changes
            opt significant changes
                I->>Q: send {nct_id, version} + correlation id
            end
        end
    end
    I->>Q: re-enqueue versions with unexplained significant changes
    I->>P: finish sync_run, set last_synced_at
    Q->>E: batch of messages
    E->>P: read significant changes of the version
    E->>B: explain (1-2 sentences, cites NCT ID)
    E->>P: store explanation, insert watchlist_feed rows for matching watchlists
```

### Assistant

```mermaid
sequenceDiagram
    participant U as User
    participant G as API Gateway
    participant A as api Lambda
    participant B as Bedrock
    participant V as S3 Vectors
    participant P as PostgreSQL

    U->>G: POST /ask (Bearer token, area or watchlist scope)
    G->>A: invoke
    A->>A: validate token (JWKS)
    A->>B: Converse with tools
    B-->>A: tool call: search_trials (English query)
    A->>V: query trial cards + metadata filter (area)
    A->>P: load matching trial versions and changes
    A->>B: tool results
    B-->>A: final answer in the user's language, with NCT IDs
    A-->>U: answer + cited trials
```

## Data Model

PostgreSQL is the source of truth; vectors are derived and can be rebuilt.

The schema is managed by Alembic; see Database Migrations.

- `users`: `id`, `cognito_sub` (unique), `created_at` (no email; Cognito owns it)
- `areas`: `id`, `slug`, `name`, `conditions` (condition terms, MeSH where
  possible), `default_filters` (active statuses), `active`, `last_synced_at`
- `user_areas`: `user_id`, `area_id`, `followed_at`
- `trials`: `nct_id` (PK), `current_version`, `first_seen_at`
- `trial_areas`: `nct_id`, `area_id` (a trial is stored once, linked to every
  area it matches)
- `trial_versions`: `nct_id`, `version`, `content_hash`, `data` (normalized
  JSON), `fetched_at`, `sync_run_id`
- `sync_runs`: `id` (correlation id), `area_id`, `kind` (first load or daily),
  `since_date`, `started_at`, `finished_at`, `status`, `fetched`,
  `new_versions`
- `trial_changes`: `id`, `nct_id`, `from_version`, `to_version`, `type`,
  `field`, `before`, `after`, `significant`, `explanation`, `detected_at`
- `watchlists`: `id`, `user_id`, `area_id`, `name`, `filters` (jsonb),
  `intent_text`, `intent_embedding`, `created_at`
- `watchlist_feed`: `watchlist_id`, `change_id`, `relevance`, `seen_at`

S3 Vectors index: one vector per trial, key `{nct_id}`, embedding of the current
trial card; filterable metadata `areas`, `phase`, `status`, `countries`;
non-filterable metadata `version` (the embedded version).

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

## Logging

- **Format:** Lambda's built-in JSON log format (`logging_config` in
  `infra/lambda.tf`): every Python `logging` record is one JSON line with
  `timestamp`, `level`, `message`, `logger` and `requestId`, plus any `extra=`
  fields as top-level keys. An exception is one record with `errorType`,
  `errorMessage` and `stackTrace`. No logging library and no formatter of our
  own. Application level from the `log_level` variable (default `INFO`); system
  level `INFO`, which keeps the platform `REPORT` line (duration, memory, init)
  on AWS. Locally, uvicorn and the migrate CLI print plain text.
- **Access line:** the API logs one record per request (`trialradar.access`):
  `method`, `route` (the template, never the raw path or query string),
  `status`, `duration_ms`, `api_request_id` (API Gateway's id, linking the
  gateway to the Lambda's `requestId`) and `user_id` when authenticated.
- **Errors:** every 5xx has its cause in the log: Cognito or JWKS outages as a
  WARNING with the exception, unhandled errors as one ERROR record from Mangum
  plus the access line with status 500. Expected 4xx results get no extra line.
- **Never logged:** the Cognito `sub`, emails, tokens, passwords, query strings
  or request bodies. A user appears only as our internal `users.id`. A unit test
  runs the auth flow and searches every log record for these values.
- **Correlation:** the ingest run id (`sync_runs.id`) travels as an SQS message
  attribute and is logged by both ingest and explain, so one change can be
  traced end to end (see Ingestion).
- **Noise:** `trialradar/logs.py` mutes libraries that log at INFO without
  value (Alembic plugins, botocore, Mangum's own access line). It runs when the
  `trialradar` package is imported, because Alembic logs while it is imported.

## Code Structure

```
src/trialradar/
├── config.py        settings from environment (pydantic-settings)
├── handlers/        Lambda entry points: api, ingest, explain, migrate
├── api/             FastAPI app, routers (incl. /auth) and dependencies
├── auth/            access token validation (framework-free)
├── areas/           area presets (data) and the follow service
├── ingest/          ingestion service (fetch, version, diff, enqueue)
├── explain/         change explanation and watchlist matching
├── agent/           assistant loop and tools
├── domain/          pure logic (normalization, hashing, diffing, trial card, filters)
├── clients/         ports and adapters for external services
├── db/              SQLAlchemy models, session, repositories, Alembic config
└── migrations/      Alembic environment and revision scripts
```

All Lambda functions use the same image and differ only in the handler
command: `trialradar.handlers.api.handler`,
`trialradar.handlers.ingest.handler`, `trialradar.handlers.explain.handler`,
and `trialradar.handlers.migrate.handler`. (The skeleton's `summary` package and
handler become `explain` in phase 2.)

Layer rules, enforced by import-linter in CI:

- `ingest` and `explain` must not import each other; they meet only through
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

## Sizing Constraints

Design limits per area. They keep every Lambda invocation well inside its time
budget and keep watchlists meaningful; they were validated against real
ClinicalTrials.gov data before phase 1.

| Constraint | Limit | Effect |
|---|---|---|
| Active trials per area | 5,000 | A preset must stay below it; a first load above it fails its sync run with a clear error instead of running long. |
| First-load chunk | 2,000 trials (2 API pages) per invocation | A larger first load checkpoints its page token in the sync run and continues in a follow-up invocation. |
| Daily sync | all statuses, updated since the last sync | Small by nature; no chunking needed below the area limit. |
| Watchlist preview | exact match count + up to 5 examples; soft limit 200 matches | Above 200 the preview flags the watchlist as broad and the assistant suggests narrowing it; saving is still allowed. 0 matches is flagged too. |
| Feed backfill for a new watchlist | 30 days | Configurable. |

All limits are settings, so they can follow the data without code changes.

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
5. **One pipeline per area, shared by all users.** Cost and load grow with the
   number of areas, not users or watchlists. Watchlists are a matching step at
   the end.
6. **Versioned snapshots with content hashes, diffed in the domain.** A new
   version only when the normalized content changes; changes are classified by
   pure functions, so significance rules are unit-tested without I/O.
7. **LLM only where it adds value.** Explanations of significant changes,
   assistant answers and watchlist proposals. Trials are represented by a
   deterministic trial card embedding, not an LLM summary.
8. **Watchlist membership by filters, relevance by embedding.** Membership is
   deterministic SQL a user can understand; the intent statement only ranks.
9. **S3 Vectors for embeddings.** Chosen to learn a vector store beyond
   pgvector. Accepted cost: two-step retrieval (vectors, then PostgreSQL)
   instead of a single SQL query.
10. **Reconciliation instead of a transactional outbox.** Simpler, and lost
    messages recover on the next run.
11. **Cognito with token validation in FastAPI.** Validation does not depend on
    the gateway, so local runs and tests behave like production. A gateway JWT
    authorizer is the outer layer (`infra/apigw.tf`).
12. **Assistant with a time and tool budget.** Keeps requests under the gateway
    timeout; an asynchronous job endpoint is the fallback. Tool queries in
    English, answers in the user's language.
13. **OpenTofu and Floci.** Infrastructure as code that targets both the local
    emulator and AWS.
14. **Async I/O throughout.** SQLAlchemy with asyncpg, async ports and services.
    The gain on Lambda comes from concurrency inside one invocation: ingestion
    fetches pages concurrently, the explain worker processes a batch
    concurrently (bounded), and the agent can run independent tool calls in
    parallel. boto3 is synchronous, so AWS adapters wrap it in
    `asyncio.to_thread`.

## Known Limits and Risks

- **History starts at the first load.** The source API does not provide earlier
  versions, so a new area has an overview but no changes yet.
- **Freshness.** The data is only as current as sponsors keep their records.
- **Demo data.** The demo needs a fixture with a synthetic significant change
  (for example, a trial moving to "terminated"), so it does not depend on real
  changes happening in the demo window.
- **Gateway timeout.** HTTP API cuts requests at 30 seconds. Local Ollama on CPU
  is slow, so assistant timing is measured on Bedrock, not locally.
- **Filtered vector queries** may return fewer than top K results when few
  vectors match the filter.
- **S3 Vectors writes** are batched (up to 500 vectors per call).
- **Embedding dimensions differ** between local and AWS models, so the index
  dimension is a per-environment variable.
- **Local gateway URL needs DNS.** `*.localhost.floci.io` is public DNS that
  resolves to `127.0.0.1`; without internet access the name does not resolve.
  `make dev` and direct Lambda invokes work offline.
- **Floci differs from AWS.** Bedrock `InvokeModel` is always a stub, so local
  embeddings go to Ollama directly. Floci writes no platform log lines (`START`,
  `END`, `REPORT`), so durations and cold starts are visible only on AWS. IAM enforcement is on
  (`FLOCI_SERVICES_IAM_ENFORCEMENT_ENABLED=true`): Lambda role credentials are
  checked against their policies, down to resource ARNs, so a missing
  permission fails locally. The host's `test`/`test` keys keep full access.
- **Event loops on Lambda.** Worker handlers call `asyncio.run` per invocation,
  and asyncpg connections are bound to the loop that opened them. On Lambda the
  engine uses `NullPool` so no connection outlives its loop; RDS Proxy keeps
  connection setup cheap in production.
- **Data quality.** Trial records are partly free text with missing fields;
  normalization flags incomplete records instead of dropping them.

## Phases

Done: local environment, Cognito auth, migrations, API on Lambda behind API
Gateway. Then:

1. Areas and ingest per area with versions (includes measuring real numbers).
2. Diff and classification, change explanations.
3. Embeddings and the assistant over an area.
4. Watchlists via the assistant, matching and the feed.
5. Stretch: weekly email digest, minimal frontend.

## Open Questions

- *Open:* where trial card embeddings are computed (in ingest or a separate
  queue consumer), decided in phase 3.
- *Open:* AWS account for a final deployment (sandbox) and RDS sizing.
- *Open:* source of `TRIALRADAR_DATABASE_URL` on AWS (Secrets Manager or RDS
  IAM auth). Locally it is a plain environment variable from OpenTofu; the
  Lambda reads the same variable name in both environments.
