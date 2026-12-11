# TrialRadar: Architecture

Status: agreed baseline 2026-12-08; change tracking and watchlists agreed
2026-12-09; MeSH topics and bundles instead of areas agreed 2026-12-10 and
built in phase 1. Items marked *open* are still to be confirmed.

Phase 1 sections (Topics and Bundles, Ingestion, Serving, Data Model,
Deployment, Logging, Sizing Constraints) describe what is built. Sections for
later phases (change detection, explain, embeddings, assistant, watchlists)
still say "area" where a topic or bundle will be meant; each is revised when
its phase is designed.

## Summary

TrialRadar tracks changes in public clinical trials from ClinicalTrials.gov and
explains what they mean. Users follow MeSH topics (conditions, from the
ClinicalTrials.gov catalog) or admin-curated bundles of them (rheumatology
first), see an overview of a topic's trials, ask an AI
assistant about them in their own language, and build watchlists that show only
the significant changes relevant to them, each with a short explanation.

It is an event-driven serverless system on AWS. Lambda functions built from one
container image: **ingest** loads and versions the trials of every followed
topic and detects what changed, **explain** writes a short AI explanation for each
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
2. Follow topics found by search, or a bundle (a curated set of topics).
3. A topic nobody followed before starts its first load. As soon as it
   finishes the user sees the topic's trials, filtered by status, phase and
   country.
4. The user asks the assistant questions about their topics in their own
   language.
5. The user describes a problem; the assistant proposes a watchlist (filters,
   intent statement, match count, examples); the user confirms or edits it.
6. From the next sync on, the watchlist feed shows significant changes to its
   trials, each with a short explanation.

**Core principle:** one ingest pipeline for every followed topic, shared by
all users. Never a pipeline per user or per watchlist. Watchlists are a
matching step at the end of the pipeline.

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
            iq[[SQS ingest queue<br/>+ DLQ]]
            ingest[ingest<br/>one page per message]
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

    ctgov -->|pages of trials| ingest
    sched -->|plan_daily| iq
    api -->|first load on follow| iq
    iq --> ingest
    ingest -->|next page| iq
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
event: a queue message (ingest, from the schedule, a follow or its own
previous page; explain), or an HTTP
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

- A **topic** is a MeSH condition term from ClinicalTrials.gov (`mesh_id`,
  `term`, `study_count`). The catalog run refreshes all topics weekly (6,055 on
  2026-12-10); topics are never deleted, and a followed topic that drops out
  of the catalog keeps its row with `study_count` 0 and a WARNING.
- A **bundle** is an admin-curated set of topics (`slug`, name, description,
  `published`, `archived_at`). Presets are data (`bundles/presets.py`); the seed
  inserts a preset only when its slug is missing and never touches an existing
  bundle. Rheumatology has 10 topics.
- A user follows topics (`user_topics`) and published bundles (`user_bundles`).
  The view `followed_topics` unions both; only followed topics are ingested.
  At most `max_followed_topics` (50) direct follows per user: a noise limit,
  not a cost guard.
- **First load on the 0 → 1 transition.** A topic follow, a bundle follow, or
  a topic added to a published bundle that gives a topic its first follower
  starts its first load in the same transaction that locks the topic rows
  (lock order: user, bundle, topics by `mesh_id`; `FOR NO KEY UPDATE`).
  The page message is sent after the commit; a failed send still answers 202
  and logs an ERROR, and the next `plan_daily` starts the load (topics
  followed and never loaded). A re-follow loads again unless the topic was
  loaded within `refollow_reload_after_hours` (24 h).
- Topics above `topic_max_studies` (25,000; 37 topics on 2026-12-10) cannot be
  followed or added to a bundle: 422 "search for a narrower term". Search still
  lists them with `followable: false` and the reason.
- Unfollowing the last follower (or archiving a bundle) stops the topic's
  ingestion; its data is kept.
- Every follow transition sets `lock_timeout` to `api_lock_timeout_seconds`
  (5 s); a timeout answers 503 with `Retry-After`. The catalog swap locks all
  topics in `mesh_id` order first, so it never deadlocks with a follow.
- **Search:** `pg_trgm` word similarity (`<%`, threshold 0.45, measured on the
  real catalog) or an escaped `ILIKE` substring, ordered by similarity, then
  `study_count`. Topics with `study_count` 0 are hidden unless followed.

### Ingestion (`ingest`)

A **sync run** is a chain of page messages on the ingest SQS queue: one
message `{kind: "page", sync_run_id, page_seq}` per page of up to 1,000
studies. The handler fetches the page with the run's frozen query and
checkpoint token, stores it in one transaction that also advances the
checkpoint (`save_page`, the authority on duplicates), and only after that
commit sends the next page. A duplicate or late message is acked without
calling the API. The run id travels as the `sync_run_id` message attribute and
in every log line: it is the correlation id.

Run kinds:

| Kind | Started by | Query | Keeps |
|---|---|---|---|
| `first_load` | a 0 → 1 follow, or `plan_daily` for a followed topic never loaded | `AREA[ConditionMeshId]X OR AREA[ConditionAncestorId]X`, all statuses | all |
| `daily` | `plan_daily`, one global run once any topic is loaded | updated since the watermark minus one day (posting dates are US Eastern) | trials of followed topics, or already tracked |
| `catalog` | `plan_daily` weekly (`catalog_auto_start`, off locally), or `make catalog` | all studies, MeSH fields only | no trials: refreshes topics, queues NCT IDs |
| `backfill` | `plan_daily` when NCT IDs are pending | `filter.ids`, batches of 400 IDs (URLs above about 8 KB fail with 414) | all |

- `plan_daily` (EventBridge Scheduler at 06:00 UTC, or `make plan`) resumes
  stale runs from their checkpoint (no heartbeat for 2 h), then starts what is
  due: first loads, the daily run, the catalog run, a backfill. Repeating it
  starts nothing twice.
- A trial is stored once (`trials`) and linked to every topic it maps to
  (`trial_topics`: its condition MeSH terms and their ancestors). A new
  `trial_versions` row is written only when the `content_hash` of the
  normalized document changes, so a repeated run creates nothing new. Contacts
  are dropped in normalization and never stored.
- **Single writer:** only `save_page` writes trials, versions and
  `trial_topics`. The catalog run stages topics in `catalog_topics`, swaps them
  in on its last page, and queues into `pending_fetch` untracked trials of
  followed topics and tracked trials whose topics drifted; a backfill fetches
  them.
- **Bounded statements:** every list goes into SQL as one array parameter
  (`= ANY(:ids)`, `unnest(...)`, `jsonb_to_recordset(...)`), so a statement's
  parameter count never grows with the page (asyncpg allows 32,767; one
  Vasculitis page alone has about 32,000 trial-topic links).
- **Failures:** the source client retries timeouts, connection errors, 403,
  429, 5xx and a 200 whose body is not JSON (3 attempts, 30 s each, 20 s wait
  budget), so a page takes about 110 s at worst; other 4xx fail the run at
  once. A failed message is retried by SQS (visibility 1,080 s, 6 × the 180 s
  timeout). On the last of 5 deliveries the handler fails the run with the
  error, in its own transaction, before the message goes to the DLQ. Runs
  interrupted otherwise (a timeout, a crash, a lost message) are resumed from
  their checkpoint by the next `plan_daily`. `make dlq` shows the DLQ (depth,
  kind and `sync_run_id` per message, never bodies); `make dlq-redrive` moves
  its messages back.
- **Poison trials:** a page is stored with one statement per table. When that
  raises a data or integrity error, the page is stored again trial by trial,
  each in its own savepoint (about 13 s for a full page of a broad topic); a
  trial that still fails goes to `quarantined_trials` as `data_error` with its
  error (one ERROR log) and the rest of the page is stored. Later pages and
  backfills skip it until `make quarantine-release`. Connection errors and
  timeouts still fail the page.
- **Giving up, never for good on a transient cause** (`sync_max_attempts` 3,
  `sync_max_backoff_days` 7): a stale run already resumed 3 times is failed
  instead of resumed. A topic whose first load failed 3 times in a row backs
  off: the plan loads it again 1, 2, 4 days after its last failure, then every
  7 days (one ERROR when the backoff starts; a successful load resets it). An
  NCT ID held by 3 failed backfills is quarantined as `retry_exhausted`, and
  `plan_daily` queues it again 7 days later. `make quarantine` lists both
  kinds with their reason and next retry; `make quarantine-release` releases
  everything, one trial (queued for the next backfill) or one topic.
- **Daily gap fallback:** when page 0 of a daily run reports more studies than
  its budget (60 pages of 1,000; about 2 to 3 months of updates at the measured
  ~1,000 per weekday), the run fetches nothing: it sets `reload_requested_at`
  on every followed topic, finishes as succeeded with `fallback` set (so the
  watermark moves on), and their first loads start at once. `loaded_at` stays
  set meanwhile, so overviews keep working.
- Ingest does no LLM work. Phase 2 adds the diff and the changes queue; the
  explain worker calls the LLM only for trials of followed topics.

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
API.

Built in phase 1:

| Endpoint | Purpose |
|---|---|
| `GET /topics?q=` | search topics (similarity, then study count); `followable` and the reason when not |
| `GET /topics/{mesh_id}` | one topic: study count, load state, `loaded_at`, how the caller follows it (directly, via bundles), whether it is followable |
| `GET /topics/{mesh_id}/trials` | the topic's trials, keyset on `nct_id`; filters status, phase, country; active statuses by default; always `loaded_at` and whether the topic has followers; 409 if never loaded, `load: "loading"` during a load |
| `GET /me/topics`, `PUT`/`DELETE /me/topics/{mesh_id}` | followed topics; follow (202 when it starts a first load) and unfollow |
| `GET /bundles`, `GET /bundles/{slug}` | published bundles and their topics |
| `PUT`/`DELETE /me/bundles/{slug}` | follow and unfollow a bundle |
| `GET`, `POST /admin/bundles`; `PATCH /admin/bundles/{slug}` | admin: list, create, edit, publish, archive |
| `PUT`/`DELETE /admin/bundles/{slug}/topics/{mesh_id}` | admin: add (422 above `topic_max_studies`) or remove a topic |

Planned for later phases:

| Endpoint | Purpose |
|---|---|
| `POST /ask` | the assistant, optionally scoped to a topic or a `watchlist` |
| `POST /watchlists/preview` | filters → match count and examples; nothing saved |
| `POST /watchlists`, `GET /watchlists` | create and list |
| `GET`, `PATCH`, `DELETE /watchlists/{id}` | one watchlist |
| `GET /watchlists/{id}/changes?since=&type=` | the feed: newest first, ranked by relevance |

Plus `/auth/*` (below) and `GET /health`. Every endpoint except sign-up,
confirmation, login, refresh, health and the API docs requires a valid Cognito
access token; `/admin/*` also requires the `admin` group.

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

### Pipeline

```mermaid
flowchart LR
    sched[Scheduler daily] --> plan[plan_daily]
    follow[First follower of a topic] --> ingest
    plan --> ingest[Ingest runs<br/>page by page, version]
    ingest --> diff[Diff + classify<br/>domain, pure; phase 2]
    diff -->|significant changes| q[[SQS changes]]
    q --> explain[Explain change<br/>LLM]
    ingest -->|new or changed trials| embed[Embed trial card<br/>no LLM; phase 3]
    explain --> match[Match changes<br/>to watchlists]
    match --> feed[(Watchlist feeds)]
```

### Ingestion, change detection and explanation

```mermaid
sequenceDiagram
    participant S as plan_daily or follow
    participant I as ingest Lambda
    participant C as ClinicalTrials.gov
    participant P as PostgreSQL
    participant Q as SQS
    participant E as explain Lambda
    participant B as Bedrock

    S->>P: start sync_run (correlation id, frozen query)
    S->>Q: page 0
    Q->>I: page n
    I->>C: fetch the page (up to 1,000 trials)
    loop each trial
        I->>I: normalize, compute content_hash
        alt new trial or hash changed
            I->>P: insert trial_version (version + 1), link trial_topics
            I->>I: diff with previous version, classify
            I->>P: insert trial_changes
            opt significant changes
                I->>Q: send {nct_id, version} + correlation id
            end
        end
    end
    I->>P: advance the checkpoint (same transaction)
    I->>Q: page n + 1, or finish the sync_run on the last page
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

The schema is managed by Alembic; see Database Migrations. Built in phase 1:

- `users`: `id`, `cognito_sub` (unique), `created_at` (no email; Cognito owns it)
- `topics`: `mesh_id` (PK), `term` (trigram index), `study_count`,
  `loaded_at`, `reload_requested_at`, `load_failures`, `last_load_failed_at`,
  `refreshed_at`
- `bundles`: `id`, `slug`, `name`, `description`, `published`, `archived_at`,
  `created_by`; `bundle_topics`: `bundle_id`, `mesh_id`
- `user_topics`, `user_bundles`: what a user follows, with `followed_at`;
  view `followed_topics` (direct follows plus topics of published, unarchived
  followed bundles)
- `trials`: `nct_id` (PK), `current_version`, `content_hash`, `hash_version`,
  `derived` (facts for filters), `last_update_posted`, `overall_status`,
  `phases`, `countries` (GIN indexes), `first_seen_at`
- `trial_topics`: `nct_id`, `mesh_id`
- `trial_versions`: `nct_id`, `version`, `content_hash`, `data` (normalized
  JSON), `fetched_at`, `sync_run_id`
- `sync_runs`: `id` (correlation id), `topic_id` (first loads), `kind`,
  `status` (running, succeeded, failed), `query` (frozen), `heartbeat_at`,
  `next_page_seq`, `page_token`, `total_count`, `fetched`, `new_versions`,
  `error`, `resumes`, `fallback`, `backfill_attempts` (earlier failed attempts
  of its IDs), `started_at`, `finished_at`
- `sync_run_trials`: distinct trials seen by a run (`total_count` check)
- `catalog_topics`: a catalog run's staged topics, swapped in on its last page
- `pending_fetch`: NCT IDs queued for a backfill, with `reason` and `attempts`
- `quarantined_trials`: `nct_id` (PK), `reason` (`data_error` or
  `retry_exhausted`), `error`, `first_seen_at`, `last_seen_at`, `sync_run_id`

Planned:

- `trial_changes`: `id`, `nct_id`, `from_version`, `to_version`, `type`,
  `field`, `before`, `after`, `significant`, `explanation`, `detected_at`
- `watchlists`: `id`, `user_id`, `name`, `filters` (jsonb), `intent_text`,
  `intent_embedding`, `created_at` (its scope is decided in phase 4)
- `watchlist_feed`: `watchlist_id`, `change_id`, `relevance`, `seen_at`

S3 Vectors index (phase 3): one vector per trial, key `{nct_id}`, embedding of
the current trial card; filterable metadata `topics`, `phase`, `status`,
`countries`; non-filterable metadata `version` (the embedded version).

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
2. OpenTofu applies Cognito, the Lambdas (`infra/lambda.tf`), the HTTP API
   (`infra/apigw.tf`) and the ingest queue, DLQ, Lambda and schedule
   (`infra/ingest.tf`), and writes `.env.local` including `API_URL`.
3. `make migrate-lambda` runs the migrations through the migrate Lambda.

Functions (same image, different `image_config.command`):

| Function | Handler | Timeout | Concurrency | Role permissions |
|---|---|---|---|---|
| `api` | `handlers.api.handler` | 29 s (gateway limit 30 s) | unreserved | own log group; `sqs:SendMessage` on the ingest queue (first loads); `cognito-idp:AdminConfirmSignUp` on the pool only when `cognito_auto_confirm` (local) |
| `ingest` | `handlers.ingest.handler` | 180 s, 1,024 MB (a full page is about 18 MB of JSON) | SQS mapping: batch 1, maximum concurrency 2, partial batch failures | own log group; receive, delete, attributes and visibility on the ingest queue; `sqs:SendMessage` on it (next page) |
| `migrate` | `handlers.migrate.handler` | 300 s | reserved 1 | own log group |

The ingest queue keeps messages 14 days; after 5 deliveries they move to the
DLQ. EventBridge Scheduler sends `{kind: "plan_daily"}` at 06:00 UTC; its state
is a variable, `DISABLED` in `envs/local.tfvars` so a real plan never races
integration tests (locally: `make plan`).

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
  own.
- **Size cap:** a log record factory (`logs.py`) truncates the message, the
  exception message and the stack trace to 16 KB each, with a marker; an
  oversized stack keeps its innermost frames and notes how many were dropped.
  No line can exceed CloudWatch's 256 KB event limit or break its JSON. The
  engine runs with `hide_parameters=True`, so SQL errors never carry their
  bind parameters. Application level from the `log_level` variable (default `INFO`); system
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
  attribute and is logged with every page (`sync_run_id`, `page_seq`); explain
  will log it too, so one change can be traced end to end (see Ingestion).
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
├── bundles/         bundle presets (data)
├── topics/          topic search, follows and bundles (service)
├── ingest/          ingestion service (sync runs, page by page)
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
- Services (`ingest`, `topics`, `explain`, `agent`) depend only on ports.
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

Measured on real ClinicalTrials.gov data on 2026-12-10. All limits are
settings, so they can follow the data without code changes.

| Constraint | Limit | Effect |
|---|---|---|
| Studies per followed topic | `topic_max_studies` 25,000 | 37 of 6,055 topics are above; they cannot be followed (422). |
| Page | 1,000 studies, one SQS message | About 110 s at worst with retries, inside the 180 s timeout. |
| Pages per run | first load and daily 60, backfill 50, catalog 1,400 | A run that would exceed it fails with a clear error instead of running long. The catalog is about 616 pages (16 min locally). |
| Backfill | 20,000 IDs per run, 400 per request | The rest waits for the next run. |
| Followed topics per user | 50 direct follows | A noise limit. |
| Trial-topic links per trial | average 12, p99 46, max 415 (Vasculitis trials average 38) | Statement sizes do not depend on it (array parameters). |
| Watchlist preview (phase 4) | exact match count + up to 5 examples; soft limit 200 matches | Above 200 the preview flags the watchlist as broad; 0 matches is flagged too. |
| Feed backfill for a new watchlist (phase 4) | 30 days | Configurable. |

Rheumatology (10 topics) holds 8,100 trials with 103,214 trial-topic links.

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
5. **One pipeline for all followed topics, shared by all users.** Cost and
   load grow with the number of followed topics, not users or watchlists. Watchlists are a matching step at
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
    runs pages concurrently up to the queue mapping's limit, the explain worker processes a batch
    concurrently (bounded), and the agent can run independent tool calls in
    parallel. boto3 is synchronous, so AWS adapters wrap it in
    `asyncio.to_thread`.
15. **MeSH topics instead of hand-made areas** (2026-12-10). Users follow what
    ClinicalTrials.gov itself indexes; bundles give curated starting points.
16. **One page per SQS message with a database checkpoint.** A run survives
    timeouts, retries and outages; duplicates are detected in the page's
    transaction, and a poison page fails its run on the last delivery.

## Known Limits and Risks

- **History starts at the first load.** The source API does not provide earlier
  versions, so a newly followed topic has trials but no changes yet.
- **MeSH coverage.** 21% of all studies (130,826 of 615,411) and 22% of active
  ones have no condition MeSH term, so no topic covers them and they are not
  ingested. Rheumatology loses about 6-7% against a free-text query (7,675 vs
  8,268 studies).
- **Search quality.** Typos rank the intended term behind related ones
  ("diabetis" lists Diabetic Foot first): ranking is similarity, then study
  count. Abbreviations (SLE, RA) are not found; that needs MeSH entry terms.
- **NLM-derived references.** NLM adds PubMed references (type `DERIVED`) to
  records; 25% of stored trials carry them. If they change a record's hash,
  they create versions nobody edited. `make version-noise` counts new versions
  that differ only in these; it needs daily runs first. If the share is
  significant, normalization drops them (a removed field: stored documents are
  re-normalized, no new baseline).
- **Outages.** A page survives about 110 s of source errors per delivery and 5
  deliveries (about 90 min); then its run fails and the next `plan_daily`
  starts what is still due. After 3 such failures in a row a topic or NCT ID
  backs off; after an outage of any length, ingestion recovers on its own
  within 7 days (sooner with `make quarantine-release`).
- **Daily fallback gap.** When a daily run falls back to reloads, tracked
  trials outside the followed topics (kept because a topic was once followed)
  miss the changes of that gap until the weekly catalog run queues the ones
  whose topics drifted; changes that keep their topics are not caught up.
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
Gateway, phase 1. Then:

1. Topics, bundles and ingest with versions (done 2026-12-10).
2. Diff and classification, change explanations.
3. Embeddings and the assistant over an area.
4. Watchlists via the assistant, matching and the feed.
5. Stretch: weekly email digest, minimal frontend.

## Open Questions

- *Open:* where trial card embeddings are computed (in ingest or a separate
  queue consumer), decided in phase 3.
- *Open:* AWS account for a final deployment (sandbox) and RDS sizing.
- *Open:* how the ingest Lambda reaches both the internet (ClinicalTrials.gov)
  and a private RDS in a VPC. Options: a NAT gateway (simplest, a fixed
  monthly cost); a fetch Lambda outside the VPC handing pages to a writer
  inside it (no NAT; pages above the 256 KB SQS limit need S3); a public RDS
  endpoint with TLS and IAM auth (no VPC, a wider attack surface). Undecided.
- *Open:* source of `TRIALRADAR_DATABASE_URL` on AWS (Secrets Manager or RDS
  IAM auth). Locally it is a plain environment variable from OpenTofu; the
  Lambda reads the same variable name in both environments.
