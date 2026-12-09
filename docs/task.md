# TrialRadar: Task Description

## Overview

TrialRadar tracks changes in public clinical trial data from ClinicalTrials.gov
and explains what they mean. Users follow a therapeutic area, ask questions about
its trials in natural language, and build watchlists that report the changes
relevant to them: a trial terminated, an enrollment target raised, new countries
added, a primary outcome amended, results posted.

The intended user works in clinical operations or competitive intelligence at a
trial sponsor or CRO and today follows competitor trials by hand.

The project is built during a three-week Python mentorship. It must use Python
and AWS services, and it must include an API with authentication, a data
pipeline, and an AI component.

## Goals

- Keep a versioned copy of the trials in each followed therapeutic area.
- Detect what changed between versions and separate significant changes from noise.
- Explain significant changes in plain language.
- Let users explore an area through an AI assistant in their own language.
- Let users define, with AI help, what they want to track, and show them only
  the changes that matter to them.

## Functional Requirements

### Users and authentication

- Users can sign up, log in, and refresh their session.
- Authentication is handled by Amazon Cognito.
- Every API endpoint except sign-up, confirmation, login, session refresh,
  health checks and API documentation requires a valid access token.

### Therapeutic areas

- The system offers predefined therapeutic areas (for example, rheumatology), each
  defined as a set of conditions.
- A user follows one or more areas.
- Data for an area is collected once and shared by everyone who follows it. An
  area is refreshed while at least one user follows it.
- By default an area covers active trials (recruiting, not yet recruiting,
  active but not recruiting).

### Ingestion and versioning

- A scheduled job fetches trials of every followed area from the
  ClinicalTrials.gov API, normalizes them and stores them.
- A trial gets a new version only when its normalized content changes.
- Running the ingestion twice with the same source data must not create
  duplicates or new versions.
- When a user starts following a new area, its first load starts right away.

### Change detection

- Each new version is compared with the previous one.
- Changes are classified by type: status, termination and its reason, enrollment
  target, locations and countries, primary outcomes, eligibility criteria,
  posted results.
- Changes to administrative fields (verification dates, contacts, wording) are
  stored but not reported.
- Every significant change gets a short AI explanation of what changed and what
  it likely means.
- Lost or failed explanation tasks must be recoverable without reprocessing
  unchanged trials.

### Area overview

- For a followed area, the user sees a current overview: trials by phase, status,
  sponsor and country. This is available from the first load, before any changes
  exist.

### AI assistant

- Users ask questions about the trials of an area in natural language, in their
  own language, and get answers in the same language.
- Answers are based only on stored data and cite the trials they rely on by NCT ID.
- The assistant can answer questions about changes over time (for example,
  which phase 3 trials were terminated this year and why).

### Watchlists

- Users create watchlists inside an area. A watchlist has structured filters
  (conditions, phase, status, countries, sponsor type) and a one-sentence
  statement of what the user is looking for.
- Users can build a watchlist by describing their problem to the assistant. The
  assistant proposes filters and a statement, shows how many trials match with
  examples, and the user confirms or edits before anything is saved.
- Filters decide which trials belong to a watchlist. The statement is used only
  to rank results by relevance.
- Each watchlist has a feed of significant changes to its trials, newest first,
  ranked by relevance and filterable by change type.

## Non-Functional Requirements

- The whole system runs locally, with AWS services emulated, so no AWS account is
  needed for development.
- Infrastructure is defined as code, and the same definitions can target real AWS.
- Application code does not change between local and AWS environments; only
  configuration does.
- Language models are used only where they add value (change explanations,
  assistant answers, watchlist proposals), not for every stored trial.
- Core flows are covered by automated tests, including integration tests against
  the emulated AWS services.

## Constraints

- Only public data from ClinicalTrials.gov is used.
- The system explains trials and changes. It does not give medical advice and
  does not assess whether a person is eligible for a trial.
- Change tracking starts when an area is first loaded; earlier history is not
  available from the source.

## Out of Scope

- A frontend application, unless time remains at the end. The API documentation
  UI is sufficient for demonstration.
- Data sources other than ClinicalTrials.gov.
- Patient-facing trial search.

## Stretch Goals

- A weekly email digest of significant changes per watchlist.
- A minimal frontend for the main flow.

## Deliverables

- Working source code with a README that explains how to run the system locally.
- Infrastructure as code for all AWS resources.
- Automated tests.
- A demo showing: following an area, the area overview, a question to the
  assistant, building a watchlist through the assistant, and a change appearing
  in the watchlist feed with its explanation.

## Timeline

The project runs for three weeks, ending with a demo to the mentor.
