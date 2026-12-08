# TrialRadar: Task Description

## Overview

TrialRadar is a backend service for exploring public clinical trial data from
ClinicalTrials.gov. It keeps a versioned local copy of trial records, generates
AI summaries of each trial, and lets authenticated users ask questions about the
trials in natural language.

The project is built during a three-week Python mentorship. It must use Python
and AWS services, and it must include an API with authentication, a data
pipeline, and an AI component.

## Goals

- Ingest clinical trial data from a third-party API on a schedule.
- Keep every change to the data traceable through versioned snapshots.
- Process only what changed between snapshots.
- Generate AI summaries and make trials searchable by meaning, not only by keywords.
- Let users query the data in natural language through an authenticated API.

## Functional Requirements

### Users and authentication

- Users can sign up, log in, and refresh their session.
- Authentication is handled by Amazon Cognito.
- Every API endpoint except health checks requires a valid access token.

### Data ingestion

- A scheduled job fetches clinical trial records from the ClinicalTrials.gov API.
- Fetched records are normalized into a consistent internal format and stored in a database.
- Ingestion is limited to one therapeutic area to keep the data volume manageable.
- Running the ingestion twice with the same source data must not create duplicates.

### Versioning

- Each ingestion run produces a snapshot of the trial data for a given period.
- A trial gets a new version only when its content changes.
- Everything derived from a trial (summaries, embeddings) is tied to a specific version.
- When a new snapshot is taken, only new or changed trials are sent for further processing.

### AI summaries

- Each new or changed trial version triggers a summary task through a message queue.
- A separate service consumes these tasks, generates a summary of the trial, and
  stores it together with a vector embedding for semantic search.
- Lost or failed tasks must be recoverable without reprocessing unchanged trials.

### Querying

- Users send a question in natural language to the API.
- The system finds relevant trials using the stored summaries and embeddings and
  answers based only on that data.
- Every answer references the trials it is based on by their NCT ID.

## Non-Functional Requirements

- The whole system runs locally, with AWS services emulated, so no AWS account is
  needed for development.
- Infrastructure is defined as code, and the same definitions can target real AWS.
- Application code does not change between local and AWS environments; only
  configuration does.
- Core flows are covered by automated tests, including integration tests against
  the emulated AWS services.

## Constraints

- Only public data from ClinicalTrials.gov is used.
- The system explains and summarizes trials. It does not give medical advice and
  does not assess whether a person is eligible for a trial.

## Out of Scope

- A frontend application. The API documentation UI is sufficient for demonstration.
- Data sources other than ClinicalTrials.gov.
- Multi-tenant support.

## Deliverables

- Working source code with a README that explains how to run the system locally.
- Infrastructure as code for all AWS resources.
- Automated tests.
- A demo showing ingestion, versioning, summary generation, and querying through
  the authenticated API.

## Timeline

The project runs for three weeks, ending with a demo to the mentor.
