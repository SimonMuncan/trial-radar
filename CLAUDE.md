# TrialRadar

Python mentorship project (3 weeks). TrialRadar tracks changes in public
clinical trials from ClinicalTrials.gov and explains what they mean. Users follow
MeSH topics (conditions) or curated bundles of them (rheumatology first), see a
topic's trials, ask an AI assistant about them in their own language, and build
watchlists, with the assistant's help, that show only the significant changes
relevant to them, each with a short AI explanation. One ingest pipeline for all
followed topics is shared by all users; watchlists are a matching step at its
end. Serverless on AWS Lambda with an authenticated API. Simon is the mentee;
decisions are agreed with him before a new phase starts.

Read first:
- `docs/task.md`: what the system must do (requirements only)
- `docs/architecture.md`: how it is built, all agreed decisions, open questions

## Environment

- Runs in WSL2 (Ubuntu); the repo lives in the WSL filesystem, not under `/mnt/c`.
- Python via uv. Never use pip or a hand-made venv.
- AWS is emulated by Floci (`http://localhost:4566`). boto3 picks it up from
  `AWS_ENDPOINT_URL`; application code never branches on environment.
- Postgres 17 and optional Ollama run in Docker Compose.

## Commands

```bash
make install     # uv sync
make check       # ruff, format, mypy --strict, import-linter, pytest (run before every commit)
make dev         # API on http://localhost:8000/docs with reload
make up          # Floci + Postgres      | make up-llm: + Ollama with models
make infra       # build image + OpenTofu apply against Floci; writes .env.local (incl. API_URL)
make migrate     # Alembic upgrade from the host | make migrate-lambda: via the migrate Lambda
make test-integration  # integration tests against the local stack (Floci, Postgres, gateway)
make test-live   # contract tests against the public ClinicalTrials.gov API (needs internet)
make doctor      # end-to-end smoke test of the local stack
make plan        # run the daily ingest plan now | make catalog: start a catalog run
make dlq         # ingest DLQ depth, kind and sync_run_id per message | make dlq-redrive
make quarantine  # trials and topics ingest gave up on | make quarantine-release [ID=...]
```

## Architecture rules

- Event-driven serverless: Lambdas from one image (`handlers/api.py`,
  `handlers/ingest.py`, `handlers/explain.py`, plus `handlers/migrate.py` for
  deployments), API Gateway HTTP API, SQS, EventBridge Scheduler, Cognito,
  S3 Vectors, Bedrock, PostgreSQL.
- Floci runs with IAM enforcement and TLS: every Lambda role needs explicit,
  resource-scoped permissions, or the call fails locally with AccessDenied.
- Hexagonal inside `src/trialradar/`:
  - `domain/` is pure logic, no I/O
  - services (`ingest/`, `explain/`, `agent/`) depend only on ports in `clients/ports.py`
  - the skeleton's `summary` package and handler become `explain` in phase 2
  - adapters in `clients/` and `db/`; entry points in `api/` and `handlers/`
- Handlers are thin: parse the event, call a service, nothing else.
- `ingest` and `explain` never import each other; they communicate only via the
  SQS message `{nct_id, version}` and the database. import-linter enforces this.
- Async everywhere (SQLAlchemy + asyncpg). Wrap boto3 calls in `asyncio.to_thread`.
  Lambda handlers call `asyncio.run`; the engine uses NullPool on Lambda.
- API requests must finish under 30 s (HTTP API limit). The agent has a 25 s
  budget and at most 4 tool calls.
- Auth: Cognito. FastAPI validates access tokens itself via JWKS
  (`token_use == "access"`, `client_id`; access tokens have no `aud`).

## Conventions

- Code, comments, docs and commit messages in English.
- Conventional commits: `feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `chore:`.
- Type hints everywhere; `make check` must pass.
- Logs: one JSON record per event via `logging` with `extra=` fields. Never log
  the Cognito sub, emails, tokens, passwords, query strings or request bodies;
  a user appears only as `users.id`.
- New behavior comes with unit tests; integration tests are marked `integration`
  and run against the local stack. Repository and service tests use a throwaway
  database per session; tests through deployed Lambdas use the dev database and
  delete only their own rows (`deployed_email`). A session check fails the run
  if any dev table's row count changed.
- `.env` holds only pinned image digests and is committed.
- Migrations: a committed migration may be edited only while it is not pushed;
  once pushed, every change is a new migration.

## Workflow

- Never commit or push; Simon commits himself. Stop after `make check` passes.
- Agree on the design of each new phase with Simon before writing code.

## Status

- Done: local dev environment (Floci, Postgres, Ollama, OpenTofu, smoke test),
  project skeleton with ports and stubs, architecture doc, Cognito auth (user
  pool in OpenTofu, `/auth/*` endpoints, JWKS validation, just-in-time user
  rows, `admin` group), Alembic migrations, API on Lambda behind API Gateway
  (JWT authorizer with access-token scope, api and migrate Lambdas with
  least-privilege roles, content-tagged image), structured JSON logging
  (access line per request, 5xx causes).
- Product direction changed on 2026-12-09 to change tracking with areas and
  watchlists (`docs/task.md`, `docs/architecture.md`). Phases:
  1. Areas and ingest per area with versions (includes measuring real numbers).
  2. Diff and classification, change explanations.
  3. Embeddings and the assistant over an area.
  4. Watchlists via the assistant, matching and the feed.
  5. Stretch: weekly email digest, minimal frontend.
- Phase 1 done (2026-12-10): MeSH topics and bundles instead of areas, the
  topics/bundles/admin API, ingest as SQS page chains (first load, daily,
  catalog, backfill runs) with the ingest Lambda and daily schedule.
- Next: phase 2 (design agreed with Simon first).
