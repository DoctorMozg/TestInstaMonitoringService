# Backend architecture for comment-triggered automations

<!-- mz-gov:agdr start -->
agdr_id: agdr-2026_11_28_govern_backend_arch
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: draft
human_signoff: drmozg@2026-11-28T18:35:20Z
<!-- mz-gov:agdr end -->

Status: draft. This document is a view over ADR-0001 to ADR-0008. It adds no decision of its own:
every design statement cites the ADR that decides it, every other statement is a given (see
Givens), and anything the build needs that no ADR decides is listed under Open questions.

## Links

| ADR | Title | Path |
|---|---|---|
| ADR-0001 | Execution substrate for automation runs: own Postgres tables and job queue | docs/decisions/0001-execution-substrate.md |
| ADR-0002 | Correlating DMs to waiting runs: one open question per user, newer questions queue | docs/decisions/0002-wait-correlation.md |
| ADR-0003 | Automation definition model: versioned linear steps with typed registries | docs/decisions/0003-automation-model.md |
| ADR-0004 | Process topology and module boundaries: one codebase and one Postgres, api and worker roles | docs/decisions/0004-process-topology.md |
| ADR-0005 | Send reliability: attempt records, per-step-type handling of ambiguous sends, classified errors | docs/decisions/0005-send-reliability.md |
| ADR-0006 | Stack and TypeScript 7 toolchain | docs/decisions/0006-stack-toolchain.md |
| ADR-0007 | Minor decisions: identifiers, storage conventions, logging, defaults | docs/decisions/0007-minor-decisions.md |
| ADR-0008 | Data model and operational details: run states, keys, indexes, metrics, scheduling, management routes | docs/decisions/0008-data-model-and-operations.md |

ADR-0001 carries a first signed amendment: a dead `reply_comment` job ends that step `unknown` and the run
continues (ADR-0005). A second signed amendment touches ADR-0001, ADR-0004, ADR-0006 and ADR-0008:
`pnpm db:migrate` lives in `src/app/migrate.ts`, dead `subscription_check` jobs are purged after 7
days and kept out of the customer dead-job list, ingest writes one webhook request in one statement,
and ADR-0008 gains rows 15-19. A third signed amendment touches ADR-0001 and ADR-0008: `jobs` gains
`finished_at`, from which the 7-day purges count; the claim also skips `subscription_check` while
the `'*'` row is paused; `jobs/` gains the operations `purge`, `enqueueMany`, `queueHealth` and
`subscriptionHealth`; a per-account subscription-health gauge replaces the dead-count alert; a null
or unknown step type in `onDead` fails the run; and an undecodable webhook item no longer fails its
request (ADR-0008 rows 5, 7, 9, 15, 16, 20-22 and the metric map). A fourth signed amendment touches
ADR-0001 and ADR-0008: gauges that report an age export an absolute Unix timestamp and the alert
rule computes the age; each sampler pass records its own run time, and a sampler-alive alert pair
(staleness and worker absence) guards every other database-derived alert; the subscription gauge
becomes `subscription_last_ok_timestamp_seconds` and covers only accounts with `send_state =
'active'`; the ticker enqueues the checks through `jobs/enqueueMany`; the decode-fallback row always
inserts, and an operator re-decode script is the replay path; and ADR-0001's port list and Affected
components name `enqueueMany`, `purge`, `queueHealth`, `subscriptionHealth` and `finished_at`
(ADR-0008 rows 5, 9, 12, 16, 20 and the metric map). A fifth signed amendment touches ADR-0001,
ADR-0005, ADR-0006 and ADR-0008: `subscription_check` jobs set `jobs.account_id` and `listDead`
leaves the kind out; every alerted counter with finite labels is created at 0 for each label
combination at startup, while the queue ages stay ages; a dead send job settles its step from its
latest attempt, so a latest attempt `unknown` is treated as delivered and only no attempt or a known
failure ends the run `send_failed`; ingest strips `\u0000` from every stored payload and counts it
in `inbox_nul_stripped_total`; ADR-0001's port gains the read-only `liveJobsOfVersion`, `enqueue`
no longer lists api ingest, `retention_sweep` continues through `reschedule`, `retryDead` also
clears `finished_at`, and its Observability rule names `queueHealth`, the sampler and
`jobs_claim_seconds`; ADR-0006 says `finished_at` drives job retention; and `GET /inbox-events`
pages key on `(received_at, id)` with a second index for unfiltered pages (ADR-0008 rows 1, 9, 13,
16, 18 and the metric map). Across the seven amendments, ADR-0008 rows 1, 5, 7, 9, 12, 13, 15-22
and the metric map changed or were added. A sixth signed amendment touches ADR-0001, ADR-0002, ADR-0003, ADR-0004 and ADR-0008: a comment
that only an already-disabled automation would match is recorded `no_match`; ADR-0003 and ADR-0004
state the expand migrations a non-comment trigger or a second platform needs; redaction wording
follows ADR-0008 row 5; ADR-0004 points its metrics item to ADR-0008 row 9; ADR-0001's `enqueue`
consumers include the management API; and ADR-0008 row 20 says why a per-account throttle keeps
checks running. A seventh signed amendment touches ADR-0001, ADR-0003, ADR-0004, ADR-0005 and
ADR-0008: this service is Meta's registered webhook receiver; a dead job with no account is retried
by an operator script, permanently; and `accounts.send_state` gains `offboarded`, set by `POST
/account/offboard`, which cancels the account's runs and stops its checks. This document reads the
ADRs with all seven earlier amendments and the user-approved 2026-12-01 reservation/activation and
cancellation-sequence amendments in force (ADR-0001, ADR-0003, ADR-0005, ADR-0008).

This document's target path is docs/design/0001-backend-architecture.md; each ADR links back to it.

## Givens

Sources cited as givens:

- **(brief)**: the "Brief" section of README.md, saved verbatim from the assignment.
- **(research §N)**: `.mz/research/2026_11_28_research_automation_backend_strict_ts.md`, section N
  (1 automation engines, 2 durable execution, 3 webhook reliability and Meta constraints, 4 TS 7,
  5 linting, 6 Node/TS practices); **(research Contradictions)** is its "Contradictions and
  Uncertainties" section.
- **ADR-NNNN**: a platform or toolchain fact that the named ADR states; a given cites the ADR for
  the fact only, not for a decision.

What is given:

| # | Given | Source |
|---|---|---|
| G1 | Customers create automations that begin when someone comments on one of their posts. Example: on a comment "pricing", reply "Sent you a DM!", DM asking for an email, wait for the reply, then DM a link. | brief |
| G2 | How general or extensible the automation system is, is ours to decide, provided it is explained and justified. | brief |
| G3 | Receiving comments and messages, replying to comments and sending messages already exist. | brief |
| G4 | Deliverables: architecture, data model, execution model, reliability and concurrency considerations, and a short write-up on which parts used AI. | brief |
| G5 | The brief sets no load target. | brief |
| G6 | Meta webhooks arrive at least once, out of order, in batches of up to 1000 entries that can mix accounts, with no delivery id; Meta says the receiver should deduplicate. | research §3 |
| G7 | Meta expects a 200 within about 5 s, retries for up to 36 h, alerts after about 15 min of failures, can auto-unsubscribe after about 1 h of failures, and keeps no event history. | research §3 |
| G8 | Webhooks are signed with `X-Hub-Signature-256`, an HMAC-SHA256 of the raw body bytes. | research §3 |
| G9 | A private reply is addressed by `comment_id`, one per comment, within 7 days of the comment. After it, the business can send nothing more until the user replies; then messages are allowed for 24 h after the user's last message. | research §3 |
| G10 | The private-reply response returns `recipient_id`, which Meta documents as the IGSID, and a `message_id`; Meta never states that the comment webhook's `from.id` equals the IGSID. | ADR-0002, ADR-0005 |
| G11 | No Meta send API takes an idempotency key. Code 1 / subcode 1357046 can be returned for a send that went through. | research §3, ADR-0005 |
| G12 | Per-account limits: Send API 100/s for text (the Messenger rate-limit page says 300/s), private replies 750/h on posts, Conversations API 2/s. Throttling is reported through codes and the `X-Business-Use-Case-Usage` header with `estimated_time_to_regain_access`. | research §3, research Contradictions |
| G13 | Messages the business sends come back as webhooks with `is_echo: true`; comments by the account itself carry `from.self_ig_scoped_id`; DM edits arrive as separate `message_edit` events. | research §3, ADR-0002 |
| G14 | A reply to a reply attaches to the top-level comment; `GET /{comment-id}/replies` lists replies with `from`, `text`, `timestamp`. | ADR-0005 |
| G15 | Ad posts may produce duplicate comment webhooks. | ADR-0003 |
| G16 | The Human Agent tag is for a representative who replies manually within 7 days of the user's last message. | research §3 |
| G17 | TypeScript 7.0.2 ships no JavaScript compiler API; Node 24 runs `.ts` directly through type stripping when code uses only erasable syntax. | research §4 |
| G18 | The installed Node is 24.22.1, below the 24.22.3 security release; pnpm 10.10.0 and Docker 27.3.1 are installed. | ADR-0006 |

## Decision index

| ADR | Decision | Status | Covers | Body hash |
|---|---|---|---|---|
| [ADR-0001](../decisions/0001-execution-substrate.md) | Execution substrate | proposed | Runs, waits, attempts and a hand-written `jobs` queue live in our own Postgres tables, claimed with `FOR UPDATE SKIP LOCKED` under fenced leases, with timeouts as future-dated jobs and every state change committed together with the job that acts on it. | fbb62ae3ce59 |
| [ADR-0002](../decisions/0002-wait-correlation.md) | Wait correlation | proposed | An inbound DM is routed by `(platform, account_id, igsid)`, where the IGSID starts as the alias-resolved comment `from.id` and is rebound from the private reply's `recipient_id`, and a user has at most one open wait while later waits queue FIFO. | c620963d7ea0 |
| [ADR-0003](../decisions/0003-automation-model.md) | Automation model | proposed | An automation is an immutable, versioned linear list of typed steps validated by Zod against trigger, step and validator registries, with runs pinned to a version, a most-specific-then-priority winner per comment, and dedupe by comment and by user per post. | cd0d42c75f2b |
| [ADR-0004](../decisions/0004-process-topology.md) | Process topology | proposed | One codebase and one Postgres run as two roles, `api` (webhook ingest and management) and `worker` (routing, engine, sends, maintenance), with a fixed import matrix and a connection budget. | f5764232924d |
| [ADR-0005](../decisions/0005-send-reliability.md) | Send reliability | proposed | Every send writes an attempt row before the call, ambiguous outcomes are resolved per send type (reply read, echo match, or resend), errors map to eight classes, and two per-account token buckets pace sends. | d24e93ecc576 |
| [ADR-0006](../decisions/0006-stack-toolchain.md) | Stack and toolchain | proposed | Node 24.22.3+ type stripping, TS 7 `tsc --noEmit`, Oxlint with tsgolint, Kysely with `.sql` migrations, Fastify 5, Zod 4, Vitest with Testcontainers, Pino and pnpm, with all business time from an injected Clock. | d985894d3138 |
| [ADR-0007](../decisions/0007-minor-decisions.md) | Minor decisions | proposed | App-generated uuid keys, `text` + `CHECK` enumerations, `timestamptz`, `jsonb` for definitions and payloads, 90-day redaction of collected values, redacted logs, HMAC signature checks, Zod config, health endpoints, step defaults, plain templates, the email validator and gateway-token management auth. | b80d71184e5a |
| [ADR-0008](../decisions/0008-data-model-and-operations.md) | Data model and operations | proposed | Runs get four statuses with paired end reasons, trigger columns and an end time; accounts, contacts, `inbox_events`, automations and attempts get their keys, columns, `CHECK` lists and indexes; and the operational edges are fixed: `clock/` in the import matrix, `prom-client` pull metrics, non-send retry budgets, no token storage, a leaderless maintenance ticker, the `/v1` management routes, a raw-path step-type read in `onDead`, one ingest statement per webhook request that stores undecodable items instead of failing, the maintenance handlers' module and the `jobs/` operations it calls, `jobs.finished_at`, a per-account subscription-health gauge for active accounts, age gauges exported as timestamps, alerted counters created at 0 at startup, and sampler-alive alerts. | 92ca7d7ab090 |

The status column reflects each ADR’s front matter. Historical sign-offs and later amendment approvals are recorded in each linked decision.

## Context and scope

Customers of a social-media product want automations that start when someone comments on one of
their posts (G1). The reference flow replies publicly, asks for an email by DM, waits for the
answer, and sends a link once a valid email arrives (G1). Receiving comments and messages, replying
and sending already exist (G3), so this design treats Meta as an adapter behind a port (ADR-0004)
and builds no real Meta client. The api nevertheless accepts Meta's signed webhook POSTs itself, and
`subscription_check` manages the app subscription: this service is Meta's registered webhook
receiver for the app's comment and messaging fields, and the existing receiver is retired for them
(ADR-0004). Nothing else in the product consumes those webhooks; drmozg, as product owner, confirmed this on
2026-11-29 (U33, verified).

The flow pauses on a human for up to a day (ADR-0001; `collect_input.timeout` defaults to 24 h,
ADR-0003), across deploys and crashes, while Meta delivers webhooks at least once and out of order
(G6) and offers no send idempotency (G11). The
scope of this document is the backend that stores automations, turns comment and DM webhooks into
run progress, sends replies and DMs reliably, and is operated safely. It covers the architecture,
data model, execution model and reliability model the brief asks for (G4).

## Goals and non-goals

**Goals**

- Express the brief's flow and its near variants as customer data, not code (G2; ADR-0003).
- One explainable outcome for every race: duplicate and out-of-order webhooks, reply vs timeout,
  early replies, two automations asking one user, crashes mid-send (ADR-0001, ADR-0002, ADR-0005).
- Webhook acknowledgment stays within Meta's 5 s while sends are slow or backlogged (G7; ADR-0004).
- Stay inside Meta's messaging windows, rate limits and abuse rules (G9, G12; ADR-0005).
- New step types and new comment-shaped triggers need no migration (ADR-0003). A non-comment
  trigger needs one expand migration on the `runs` trigger columns (ADR-0008 row 2); a second
  platform needs one expand migration on `accounts` plus a change to the claim join in `jobs/`
  (ADR-0008 row 4, ADR-0003, ADR-0004 D5).
- Every mechanism is visible in schema and SQL a reviewer can read (ADR-0001, ADR-0006).

**Non-goals**

- Real Instagram/Meta API clients; they exist already (G3), and are assumed to cover the port's
  non-send calls and error detail too (U24, U25, verified).
- Storing Graph API page tokens; the existing integration owns them (ADR-0008 row 11; U24,
  U25, verified).
- Branching, loops or a visual flow graph in v1 (ADR-0003).
- Tag or outbound-webhook steps in v1 (ADR-0003).
- A user/login system of its own; the management API trusts a gateway-issued token (ADR-0007 row 14;
  U29, verified).
- Delivery through a Postgres outage longer than Meta's unsubscribe threshold; no webhook buffer is
  placed in front of ingest (ADR-0004).
- Exactly-once delivery to Meta, which G11 rules out; the target is bounded, visible duplicates
  (ADR-0005).
- The AI-use write-up the brief asks for (G4) is a separate deliverable.

## Architecture

Two process roles share one codebase, one image and one Postgres (ADR-0004). Postgres holds all
state, including the job queue (ADR-0001).

```
                         Meta (webhooks out, Graph API in)
                 signed POSTs |                       ^ Graph calls: comment replies,
                              |                       | private replies, DMs, reply reads,
                              v                       | subscribed_apps
+--------------------------------------+   +------------------------------------------+
| api role (<= 4 replicas)             |   | worker role (<= 8 replicas, 4 jobs each) |
| Fastify 5                            |   | claim loop + heartbeat     (jobs/)       |
|  POST webhook route (raw body, HMAC) |   | routing/  (comments, DMs, echoes)        |
|    ingest/ -> jobs.ingest()          |   | engine/   (executors, send())            |
|  management routes (gateway token)   |   | waits/    (the one wait closer)          |
|    management/  automations/         |   | platform/instagram | platform/fake       |
|  /healthz  /readyz  /metrics         |   | worker/maintenance/ (ticker, sampler,    |
|  never calls Meta                    |   |   subscription_check, retention_sweep)   |
+------------------+-------------------+   | /healthz /metrics on internal node:http  |
     ingest pool 8 | management pool 2     +-------------------+----------------------+
                   |                                           | pool 5
                   v                                           v
+-------------------------------------------------------------------------------------+
| Postgres (one database)                                                             |
|  inbox_events  jobs  runs  waits  step_executions  outbound_echoes  accounts        |
|  automations  automation_versions  contacts  contact_aliases  kysely_migration(_lock)|
+-------------------------------------------------------------------------------------+
        ^
        | customer UI -> internal gateway -> management routes
```

- `api` verifies the signature on the raw body, splits batched webhooks into one `inbox_events` row
  per `changes[]` or `messaging[]` item, and writes every row of the request with its
  `process_inbox` job in one multi-row CTE statement through `jobs/ingest(trx, inboxEvents)`; that
  is the only write the webhook route makes (ADR-0004, ADR-0001, ADR-0008 row 16). It also serves
  automation CRUD, publish, the runs view, account resume and dead-job listing (ADR-0004, ADR-0001,
  ADR-0005) under the `/v1` routes of ADR-0008 row 13. It never calls Meta; any Graph-calling
  maintenance runs as a worker job (ADR-0004).
- `worker` claims jobs and runs routing, step execution, timeouts, sends and maintenance, at most 4
  jobs at once per replica (ADR-0004).
- The only channel between the roles is Postgres: `inbox_events` and `jobs` are the api-to-worker
  contract and the cross-version contract during deploys (ADR-0004). CI runs the reference flow
  with the two roles as separate processes; one combined process is allowed for local development
  only (ADR-0004).
- Management routes sit behind an internal gateway in their own Fastify plugin; only the webhook
  route is public (ADR-0007 row 14). The webhook route's buffer parser is registered in a plugin
  scope holding only that route (ADR-0004, ADR-0006).
- Both roles serve `GET /metrics` for a Prometheus-compatible scraper: the api on its Fastify listener
  outside the management auth plugin and not exposed by the ingress, the worker on its internal
  `node:http` server beside `/healthz` (ADR-0008 row 9).
- The `platform/instagram` adapter delegates to the product's existing comment-reply and messaging
  integration, authenticating with a service credential from config; this backend stores no page
  tokens (ADR-0008 row 11). The product owner confirmed that the integration offers every call and error
  detail the port needs (U24, U25, verified).

Connection budget: api 10 per replica (ingest 8, management 2), worker 5 per replica, at most 4 api
and 8 worker replicas, 80 connections steady state and 95 of 97 usable during a one-replica surge
per role (ADR-0004), which assumes `max_connections` 100 with 3 reserved and no other clients
(U32, verified: the database is dedicated). Pool sizes come from config per role (ADR-0006). Each worker's pool of 5 also serves
the claim poll, heartbeats, the 60 s maintenance ticker and the 30 s metrics sampler (ADR-0008 rows
9, 12) beside its 4 jobs, and keeps the `pg` default of no checkout timeout (ADR-0006); U18's load
test takes them as inputs. An exhausted or hung pool stalls the sampler together with the claims;
that case is caught by the sampler-alive alerts, not by worker `/healthz`, which is liveness only
(ADR-0008 row 9 and metric map, ADR-0004).

## Module map

The import matrix and its enforcement are ADR-0004's (section "Module boundaries"), plus the
`clock/` row of ADR-0008 row 8; this table names each module's job and the ADR that decides it.

| Module | Responsibility | Decided by |
|---|---|---|
| `src/app/` | composition roots `api.ts` and `worker.ts`, and `migrate.ts`, the `pnpm db:migrate` entry point, which needs both `db/` (the migrator) and `jobs/` (the payload-version query, `liveJobsOfVersion`); imports everything | ADR-0004, ADR-0006, ADR-0001 |
| `ingest/` | signature-checked payload decoding, batch split, one `jobs.ingest(trx, inboxEvents)` call per request | ADR-0004, ADR-0007 row 8, ADR-0008 row 16 |
| `management/` | the `/v1` routes: automation CRUD and publish, overlap warning, disable modes, runs view, routing outcomes, account resume, `listDead` / `retryDead`, `accounts` upsert on first publish | ADR-0003, ADR-0004, ADR-0005, ADR-0001, ADR-0008 row 13 |
| `automations/` | definition-side registries (`schema`, `sends`), trigger and validator registries, publish validator, keyword matcher | ADR-0003 |
| `routing/` | winner selection, run creation and dedupe keys, `routing_outcome`, inbound DM routing, echo storage, `reroute_unmatched` | ADR-0003, ADR-0002, ADR-0005 |
| `engine/` | executor registry, cursor moves, `send()` and the attempt protocol, `cancel_runs` | ADR-0003, ADR-0005 |
| `waits/` | the single wait closer and promotion, imported by `routing/` and `engine/` | ADR-0002, ADR-0004 |
| `jobs/` | sole owner of the `jobs` table: ingest, enqueue, claim, activate, complete, fail, release, reschedule, heartbeat, `onDead`, dead-job operations, kind map with priorities and retry budgets (`jobs/kinds.ts`), the read-only payload-version query `liveJobsOfVersion(kind, payloadV)` that `app/migrate.ts` runs; for `worker/maintenance/`: `purge` (7-day deletes), `enqueueMany` (the ticker's bulk insert, ordered by `dedupe_key`), `queueHealth` and `subscriptionHealth` (the sampler's reads; the latter per account with `send_state = 'active'`) | ADR-0001, ADR-0006, ADR-0008 rows 10, 20, 22 |
| `platform/port` | `PlatformGateway` interface, `PlatformError {class, code, subcode, phase}`, `listCommentReplies`, `getSubscribedApps`, `subscribe` | ADR-0004, ADR-0005 |
| `platform/instagram`, `platform/fake` | adapters; import only `platform/port`; `platform/instagram` delegates to the existing integration and persists no tokens | ADR-0004, ADR-0008 row 11 |
| `worker/maintenance/` | `subscription_check`; the leaderless 60 s ticker that enqueues `subscription_check` and `retention_sweep`; the `retention_sweep` handler; the 30 s metrics sampler; reaches the `jobs` table only through the `jobs/` operations `purge`, `enqueueMany`, `queueHealth` and `subscriptionHealth` | ADR-0004, ADR-0001, ADR-0008 rows 12, 17, 22 |
| `db/` | repositories over Kysely, the migrator and `.sql` migration provider, generated `types.ts`, `enums.ts`; with `jobs/` the only importer of `kysely`; imports nothing internal | ADR-0004, ADR-0006 |
| `clock/` | `Clock` type, production Clock and monotonic stopwatch; the only place host time is read; importable by every module, imports nothing internal; only `app/` constructs the system clock | ADR-0006, ADR-0008 row 8 |
| `shared/` | imported by all, imports nothing internal; holds the metrics registry (`src/shared/metrics.ts`) | ADR-0004, ADR-0008 row 9 |

The api entry point must not reach `routing/`, `engine/` or `platform/*` transitively, and `ingest/`
never imports `routing/` or `engine/`; a script in `pnpm check:fast` enforces the matrix
(ADR-0004). The step registry is split so the api never imports executors; a key-set check at
worker startup and in CI keeps the two halves equal (ADR-0003, ADR-0004).

## Data model

Conventions for every table: primary keys are app-generated `uuid`; platform ids are `text` as
received (ADR-0007 row 1). Enumerated columns are `text` + `CHECK`, never a Postgres `ENUM`
(ADR-0007 row 2). Times are `timestamptz` (UTC), written from the injected Clock; Meta event
times are converted on write and kept in their own columns; no migration declares a time
`DEFAULT` (ADR-0007 row 3, ADR-0006). Definitions, run context and job payloads are `jsonb`,
Zod-validated on read (ADR-0007 row 4). Migrations are forward-only `.sql` files, expand-then-contract
across deploys (ADR-0006, ADR-0001).

```
automations 1--* automation_versions 1--* runs 1--* step_executions
                                           |  1--* waits
accounts (per account, plus '*')           |
contacts, contact_aliases (per account and user)
inbox_events --(process_inbox)--> jobs     outbound_echoes --(claimed by)--> step_executions
```

### `automations` (ADR-0003, ADR-0008 row 6)

| Column | Notes |
|---|---|
| `id` | uuid (ADR-0007) |
| `account_id` | queries are scoped by the token's account (ADR-0007 row 14) |
| `name` | `text NOT NULL`, 1 to 100 characters after trim, Zod-checked at the API, not unique; kept outside the definition, so a rename creates no version (ADR-0008 row 6) |
| `current_version_id` | NOT NULL; the version new runs use; `DEFERRABLE INITIALLY DEFERRED` foreign key, so create inserts the automation and publishes version 1 in one transaction (ADR-0003, ADR-0008 row 6) |
| `priority` | `int NOT NULL DEFAULT 0`; tie-breaker after scope; create without `priority` gets 0 (ADR-0003, ADR-0008 row 19) |
| `created_at` | Clock-written, no `DEFAULT now()`; a logic column for winner ordering |
| `disabled_mode` | null while enabled, else `CHECK (disabled_mode IN ('stop_new_runs', 'cancel_in_flight'))` (ADR-0003, ADR-0008 row 6) |

- Index `(account_id) WHERE disabled_mode IS NULL` for routing's load of the enabled automations
  (ADR-0008 row 7).

Run creation reads the row `FOR SHARE` and disable takes the row lock in its `UPDATE` (ADR-0003).

### `automation_versions` (ADR-0003, ADR-0008 row 6)

| Column | Notes |
|---|---|
| `id` | uuid |
| `automation_id` | owning automation |
| `version` | `int NOT NULL`, `UNIQUE (automation_id, version)`; numbered from 1 as `max + 1` by the publish transaction under a `FOR UPDATE` lock on the automation row, the lock disable already takes (ADR-0008 row 6) |
| `definition` | `jsonb`: `schemaVersion`, `trigger`, `steps[]`, stored with defaults applied at publish |
| `created_at` | Clock-written (ADR-0008 row 6) |

Rows are immutable; runs pin one through `runs.automation_version_id` (ADR-0003).

### `inbox_events` (ADR-0001 ingest and retention, ADR-0003 `routing_outcome`, ADR-0004 one row per event, ADR-0008 row 5)

Columns without a citation are ADR-0008 row 5's.

| Column | Notes |
|---|---|
| `id` | uuid; `process_inbox` dedupe key is `inbox:<id>` (ADR-0001) |
| `platform`, `account_id` | `account_id` is the webhook `entry.id` for comments and DMs (ADR-0002); nullable, and null only on a decode-fallback row whose `entry.id` is unreadable (ADR-0008 rows 5, 16) |
| `event_kind` | `text NOT NULL`, CHECK `comment`, `message`, `echo`, `message_edit`, `other` |
| `external_id` | the platform id for kinds that create an object (comment id; `mid` for `message` and `echo`); `<event_kind>:<sha256 of the item's canonical JSON>` for every other kind, so a read receipt, reaction or edit that references an existing `mid` cannot collide with that message's row |
| `event_at` | `timestamptz NOT NULL`; normalized Meta time (comment `timestamp`, messaging `timestamp`, `entry.time` as fallback, ADR-0006); a decode-fallback row whose Meta time is unreadable uses `received_at` (ADR-0008 rows 5, 16); read by ADR-0002's timestamp rule and re-route order; copied to `runs.trigger_comment_at` |
| `received_at` | `timestamptz NOT NULL`, Clock-written at ingest; the 30-day delete and the 90-day redaction of `unmatched` rows count from it |
| `sender_id` | null; comment `from.id` or DM `sender.id`, null for other kinds |
| `payload` | `jsonb NOT NULL`; the event's own `changes[]` or `messaging[]` item with its `entry.id` and `entry.time`, kept so a unit error in a time conversion can be backfilled (ADR-0006); ingest strips `\u0000`, which Postgres `jsonb` rejects, from every stored payload and counts each stripped item in `inbox_nul_stripped_total` (ADR-0008 row 16) |
| `routing_outcome` | CHECK below (ADR-0003); null until routed, and stays null after routing on echo, edit, other and self-comment rows, which no outcome describes |
| `routed_at` | null; set by the router when it finishes the event, whatever the outcome; null means not yet routed (queued, running or dead job); this, not `routing_outcome`, is the routed marker |
| `redacted_at` | null; set when an `unmatched` row is redacted |
| `decode_error` | `text NULL`; set on an item that failed decoding, which is stored as `event_kind = 'other'` with its raw item as `payload` and the hashed `external_id`; the `\u0000` stripping applies to this row too and is noted here (ADR-0008 rows 5, 16) |

- Keys: `UNIQUE (platform, external_id)`; a duplicate platform event id enqueues nothing new
  (ADR-0003, ADR-0001).
- `routing_outcome` CHECK, one list for both paths (ADR-0003): comments `started`, `no_match`,
  `deduped`, `shadowed`, `disabled`, `account_inactive`; inbound DMs `answered`, `invalid`,
  `unmatched` (ADR-0002 supplies the DM values). A comment that only an already-disabled automation
  would match is recorded `no_match`, because routing loads only enabled automations; `disabled` is
  recorded when the winner is found disabled at its `FOR SHARE` read (ADR-0003, ADR-0008 row 7).
- Indexes: `(received_at)` for the delete; `(received_at) WHERE routing_outcome = 'unmatched' AND
  redacted_at IS NULL` for the redaction; `(platform, account_id, sender_id, event_at) WHERE
  routing_outcome = 'unmatched'` for `reroute_unmatched` (ADR-0008 row 5); `(account_id,
  routing_outcome, received_at DESC, id DESC)` for `GET /inbox-events` keyset pages filtered by
  outcome and `(account_id, received_at DESC, id DESC)` for unfiltered pages (ADR-0008 rows 13,
  18).
- Retention: deleted 30 days after `received_at`, except `unmatched` rows, kept 90 days and then
  redacted: the whole `payload` becomes `{"text": "[redacted]"}` and `redacted_at` is set, while
  kind, ids, times and `sender_id` stay in their columns (ADR-0001, ADR-0007 row 5, ADR-0008 row 5).

### `runs` (ADR-0001 cursor and CAS, ADR-0002 identity, ADR-0003 keys, ADR-0007 context, ADR-0008 rows 1-3)

| Column | Notes | ADR |
|---|---|---|
| `id` | uuid | ADR-0007 |
| `automation_id` | used in `once_key` | ADR-0003 |
| `automation_version_id` | pinned version for the life of the run | ADR-0003 |
| `platform` | `text NOT NULL`; trigger column | ADR-0008 row 2 |
| `account_id` | `text NOT NULL`; the webhook `entry.id` copied from the event, always the matched automation's account; no foreign key to `accounts`, because a missing `accounts` row is a handled `permanent` failure (ADR-0005) | ADR-0008 row 2 |
| `trigger_comment_id` | `text NOT NULL`; the private reply's address | ADR-0008 row 2 |
| `trigger_parent_comment_id` | `text NULL`, null for a top-level comment; the reply read targets `trigger_parent_comment_id ?? trigger_comment_id` | ADR-0005, ADR-0008 row 2 |
| `post_id` | `text NOT NULL`; the media id `once_key` embeds | ADR-0003, ADR-0008 row 2 |
| `contact_igsid` | messaging IGSID: alias-resolved key at creation, set again when a wait opens, rebound from `recipient_id` | ADR-0002 |
| `trigger_author_id` | comment webhook `from.id`; written once, never updated | ADR-0002, ADR-0003 |
| `trigger_comment_at` | NOT NULL; copied from `inbox_events.event_at`; read by the 7-day guard | ADR-0003, ADR-0005, ADR-0008 row 5 |
| `trigger_key` | NOT NULL UNIQUE; `ig:comment:<comment_id>` | ADR-0003 |
| `once_key` | UNIQUE, nullable only for triggers that declare no once rule; `<automation_id>:ig:<post_id>:<trigger_author_id>` | ADR-0003 |
| `cursor`, `cursor_seq` | position in the step list; `cursor_seq` increments on every move | ADR-0001, ADR-0003 |
| `version` | CAS counter for every run transition | ADR-0001 |
| `status` | `text` + CHECK `active`, `ended`, `failed`, `cancelled`; `active` covers every live position, including a run whose wait is `open` or `queued` | ADR-0008 row 1 |
| `end_reason` | null while `active`; for `ended`: `completed`, `timed_out`, `invalid_exhausted`, `queue_full`, `window_guard`, `policy_migration`; for `failed`: `send_failed`, `window_closed`; for `cancelled`: `cancelled` | ADR-0002, ADR-0008 row 1 |
| `ended_at` | `timestamptz NULL`; Clock-written in the CAS that sets a terminal status | ADR-0008 row 3 |
| `context` | `jsonb`; collected values (`saveAs`), redacted 90 days after `ended_at` | ADR-0007 rows 4-5, ADR-0008 row 3 |
| `context_redacted_at` | `timestamptz NULL`; set by `retention_sweep` when it redacts `context` | ADR-0008 row 3 |
| `created_at` | Clock-written creation time; not a cancellation ordering fence | ADR-0003, ADR-0006 |
| `creation_seq` | `bigint GENERATED ALWAYS AS IDENTITY`, unique; compared with the durable cancellation intent cutoff | ADR-0003, ADR-0008 row 7 |

- The trigger columns (`platform` to `post_id`) are written once by `routing/` at insert and never
  updated. They are NOT NULL because every v1 trigger is a comment; a non-comment trigger relaxes
  them with an expand migration (ADR-0008 row 2).
- `CHECK`s: one table `CHECK` pairs each status with its allowed end reasons; another keeps
  `ended_at IS NULL` exactly when `status = 'active'` (ADR-0008 rows 1, 3).
- Indexes: `(automation_version_id, creation_seq) WHERE status = 'active'` for the `cancel_runs` scan;
  `(account_id, created_at, id)` for the runs view's keyset pages (ADR-0008 row 7); `(ended_at) WHERE
  context_redacted_at IS NULL AND ended_at IS NOT NULL` for the redaction pass (ADR-0008 row 3).

Every transition is `UPDATE runs SET cursor = ..., cursor_seq = cursor_seq + 1, version = version + 1
WHERE id = $1 AND version = $2`; 0 rows means another worker moved the run (ADR-0001). A terminal
transition sets `status`, `end_reason` and `ended_at` in that same CAS (ADR-0008 rows 1, 3). Runs are
not purged (ADR-0001).

A `cancellation_intents` row keyed by `(automation_version_id, request_id)` stores `requested_at`
as metadata and `cutoff_seq` as the greatest existing run sequence for that version, or zero.
Intent creation takes the automation's exclusive lock; run creation takes its shared lock before
sequence allocation. The intent and its `cancel_runs` job are committed together. The intent remains
through queued, running and dead job states until successful settlement, so a dead cancellation job
continues to protect covered runs until operator recovery (ADR-0003, ADR-0008 row 7).

### `step_executions` (ADR-0001 table, ADR-0005 send columns, ADR-0008 row 14)

| Column | Notes |
|---|---|
| `id`, `run_id`, `step_id`, `cursor_seq` | one row per attempt |
| `send_key` | `text NOT NULL`; the `dedupe_key` of the job that made the attempt (`prompt:<wait_id>`, `retry:<wait_id>:<n>`, the `execute_step` key) (ADR-0008 row 14) |
| `attempt` | records which try wrote the row; never drives retries (`jobs.attempts` does) |
| `channel` | CHECK `public_reply`, `private_reply`, `dm` |
| `status` | CHECK `in_flight`, `succeeded`, `failed`, `unknown` |
| `started_at`, `finished_at` | Clock times |
| `rendered_text_hash` | hash of the normalized rendered text (NFC, trimmed, whitespace collapsed) |
| `external_id`, `external_id_kind` | sent comment id or `mid`; kind CHECK `comment_id`, `mid` |
| `recipient_igsid` | null; `recipient_id` from a private reply |
| `error_class` | null; CHECK `retryable`, `ambiguous`, `rate_limited`, `abuse_warning`, `window_closed`, `already_done`, `permanent`, `expired` |
| `error_code` | null; Meta code as returned |

- Indexes: `(send_key, started_at)`, which a job uses to reconcile its own latest `unknown` attempt
  (`WHERE send_key = <its dedupe_key> ORDER BY started_at DESC LIMIT 1`) (ADR-0008 row 14);
  `(run_id, cursor_seq, started_at)` for the earliest prompt attempt (ADR-0002's timestamp rule) and
  a step's latest attempt (ADR-0008 row 7).
- The at-most-2-sends cap per step counts by step, not by `send_key` (ADR-0005, ADR-0008 row 14).

The result write is fenced by `WHERE id = $id AND status = 'in_flight'` and by the job's lease token
(ADR-0005, ADR-0001). A failed window guard still writes a `failed` row with no Meta call (ADR-0005).

### `waits` (ADR-0002)

| Column | Notes |
|---|---|
| `id`, `run_id`, `step_id` | the `collect_input` step that opened it |
| `platform`, `account_id`, `contact_igsid` | the correlation key |
| `prompt_kind` | CHECK `private_reply` (a run's first DM) or `dm` (a later in-window DM) |
| `status` | CHECK `queued`, `open`, `satisfied`, `timed_out`, `cancelled`, `expired` |
| `queued_at`, `opened_at` | Clock times |
| `prompt_sent_at`, `timeout_at` | null until the prompt send succeeds; `timeout_at = prompt_sent_at + timeout` |
| `invalid_count` | invalid answers so far |
| `end_reason` | null; CHECK `answered`, `timed_out`, `invalid_exhausted`, `send_failed`, `window_closed`, `window_guard`, `queue_full`, `cancelled`, `policy_migration` |

- Partial unique index `(platform, account_id, contact_igsid) WHERE status = 'open'`: one open wait
  per user (ADR-0002).
- Indexes: `(platform, account_id, contact_igsid, queued_at) WHERE status = 'queued'` for promotion
  (oldest first), the queue-cap count and the rebind's re-key of queued waits; `(run_id)` for the
  closer, `cancel_runs` and the runs view (ADR-0008 row 7).

### `contacts` (ADR-0002, ADR-0005, ADR-0008 row 4)

| Column | Notes |
|---|---|
| `id` | uuid primary key (ADR-0007 row 1, ADR-0008 row 4) |
| `platform`, `account_id`, `igsid` | `UNIQUE (platform, account_id, igsid)`; written under the inbound DM's `sender.id` (ADR-0002, ADR-0008 row 4) |
| `last_inbound_at` | Meta event time of the user's last DM; the 24 h guard and `dm` promotion read it; echoes and edits never update it |

The inbound-DM upsert is `ON CONFLICT (platform, account_id, igsid) DO UPDATE SET last_inbound_at =
greatest(contacts.last_inbound_at, EXCLUDED.last_inbound_at)`, so an out-of-order DM never moves the
24 h guard's reference back (ADR-0008 row 4). Lookups use the unique index and need no other
(ADR-0008 row 7).

### `contact_aliases` (ADR-0002)

| Column | Notes |
|---|---|
| `id` | uuid |
| `platform`, `account_id` | |
| `comment_author_id` | UNIQUE per account |
| `igsid` | the `recipient_id` the rebind observed |

Written only when a rebind sees `recipient_id` differ from the key; inserted `ON CONFLICT DO
NOTHING`. It is a cache the next rebind relearns (ADR-0002). Alias resolution uses the unique
`comment_author_id` index and needs no other (ADR-0008 row 7).

### `jobs` (ADR-0001)

| Column | Notes |
|---|---|
| `id` | uuid |
| `kind` | one of the kinds in the Execution model table |
| `payload`, `payload_v` | `jsonb` body plus its version; a version-stable envelope (`run_id`, `wait_id`, `account_id`) sits outside the versioned body |
| `account_id` | null; a CHECK on `kind` makes it NOT NULL for send kinds; every producer sets it when a job belongs to one account, `subscription_check` included (ADR-0008 row 13); `listDead(account)` leaves `subscription_check` out of the customer list, because it is internal maintenance watched by its own alert (ADR-0001, ADR-0008 rows 13, 20) |
| `priority` | from the kind map |
| `run_at` | claimable from this time; timeouts are future-dated jobs |
| `attempts`, `max_attempts` | `attempts` counts committed activations and is the retry counter; `max_attempts` is written at enqueue from the kind map (ADR-0005 for send kinds, ADR-0008 row 10 for the rest) |
| `attempt_started` | non-null boolean, default false; marks whether the current reservation has been activated and charged (ADR-0001) |
| `status` | CHECK `queued`, `running`, `done`, `dead` |
| `lease_token`, `lease_until` | uuid fencing token and lease expiry, both null when not running |
| `dedupe_key` | text null UNIQUE |
| `first_released_at` | null; set on the first release of an unknown kind or version |
| `last_error`, `created_at` | |
| `finished_at` | `timestamptz NULL`; Clock-written by `complete` and when a job becomes `dead`; the 7-day purges count from it, not from `created_at`, because a job can run long after `created_at` or `run_at` (ADR-0001, ADR-0006, ADR-0008 row 21); `retryDead` clears it (ADR-0001) |

- Indexes: `UNIQUE (dedupe_key)`; `(priority, run_at) WHERE status = 'queued'`; `(lease_until)
  WHERE status = 'running'`; `(account_id)` for the pause filter (ADR-0001); `(finished_at) WHERE
  status IN ('done', 'dead')` for the purge; `(account_id, finished_at) WHERE kind =
  'subscription_check' AND status = 'done'` for the subscription-health gauge (ADR-0008 rows 7, 20).
- Retention: `done` jobs deleted 7 days after `finished_at`; `dead` never purged, except dead
  `subscription_check` rows, deleted 7 days after `finished_at`, all through `jobs/purge`;
  `finished_at`, not `created_at`, drives job retention (ADR-0001, ADR-0006, ADR-0008 rows 13, 21,
  22).

### `accounts` (ADR-0005, ADR-0008 row 4)

| Column | Notes |
|---|---|
| `id` | uuid primary key (ADR-0007 row 1, ADR-0008 row 4) |
| `platform`, `account_id` | `UNIQUE (platform, account_id)` and `CHECK (platform = 'instagram')`; one row per account, plus one row `account_id = '*'` (with `platform = 'instagram'`) for app-wide pauses, seeded by the first migration (ADR-0005, ADR-0008 row 4) |
| `send_state` | CHECK `active`, `paused_abuse`, `reauth_required`, `offboarded` |
| `sends_paused_until` | null; timed throttle pause |
| `pr_tokens`, `pr_refilled_at` | private-reply bucket (capacity 20, refill 700/h) |
| `send_tokens`, `send_refilled_at` | bucket for every other send (capacity 10, refill 2/s) |
| `rate_factor`, `rate_until` | half-rate period after a resume or a 613/1996 pause |
| `paused_reason` | |

The management API upserts the row on the account's first publish with `INSERT ... ON CONFLICT
(platform, account_id) DO NOTHING`, so a publish never resets buckets or pause state (ADR-0005,
ADR-0008 row 4). On the `'*'` row only `sends_paused_until` is ever written, and listings, resume
and `subscription_check` exclude it (ADR-0005). Other tables refer to accounts by `(platform,
account_id)` text; ADR-0001's claim joins on `account_id` alone, which is exact while v1 has one
platform, and the platform `CHECK` makes that premise fail loudly (ADR-0008 row 4).

### `outbound_echoes` (ADR-0005)

| Column | Notes |
|---|---|
| `id` | uuid primary key; ADR-0005 names no key column, and ADR-0007 row 1 makes every primary key a uuid |
| `mid` | UNIQUE |
| `account_id`, `recipient_igsid` | |
| `text_hash` | hash of the normalized echo text |
| `sent_at` | Meta time of the echo |
| `claimed_by_step_execution_id` | UNIQUE null; set when a reconcile claims the echo |

- Indexes: `(account_id, recipient_igsid, sent_at)` (ADR-0005); `(sent_at)` for the 7-day delete
  (ADR-0008 row 7). Rows live 7 days (ADR-0001).

### Migration history (ADR-0006)

`kysely_migration` and `kysely_migration_lock`, maintained by the custom `.sql` migration provider.

## Execution model

### Job kinds

| Kind | Priority | Dedupe key | Producer -> consumer | Send kind | `max_attempts` |
|---|---|---|---|---|---|
| `process_inbox` | 0 | `inbox:<inbox_event_id>` | api ingest (through `jobs/ingest`, not `enqueue`) -> router | no | 10 |
| `wait_timeout` | 1 | `timeout:<wait_id>` | engine (prompt send-success transaction) -> engine | no | 10 |
| `reroute_unmatched` | 1 | `reroute:<wait_id>:<alias_id>` | engine (rebind transaction) -> router | no | 10 |
| `execute_step` | 2 | `step:<run_id>:<cursor_seq>` | router, engine -> engine | yes | 5 |
| `send_prompt` | 2 | `prompt:<wait_id>` | engine (`collect_input`, promotion) -> engine | yes | 5 |
| `send_retry_prompt` | 2 | `retry:<wait_id>:<invalid_count>` | router -> engine | yes | 5 |
| `cancel_runs` | 3 | `cancel:<automation_version_id>:<request_id>` | management API -> engine | no | 10 |
| `subscription_check` | 3 | `subcheck:<account_id>:<15-min bucket>` | maintenance ticker (`worker/maintenance/`) -> worker | no | 3 |
| `retention_sweep` | 3 | `sweep:<day>` | maintenance ticker (`worker/maintenance/`) -> worker | no | 10 |

Kinds, keys and producers are ADR-0001's; priorities are also fixed by ADR-0004. Lowest priority number
is claimed first, so a backlog of paced sends cannot starve routing or timeouts (ADR-0004).
`max_attempts` is ADR-0005's for send kinds and ADR-0008 row 10's for the rest; the values sit in
`jobs/kinds.ts` beside the priority map and are written to `jobs.max_attempts` at enqueue.

Queue mechanics (ADR-0001):

- `enqueue` is `INSERT ... ON CONFLICT (dedupe_key) DO NOTHING`; a conflict returns "already
  enqueued" and never rolls back the caller. Api ingest does not call it: the webhook route writes
  only through `ingest` (ADR-0001 port).
- `claim` selects `queued` jobs with `run_at <= $now` plus `running` jobs whose lease expired,
  `FOR UPDATE OF jobs SKIP LOCKED`, `ORDER BY priority, run_at`, skipping send kinds of paused
  accounts or while the `'*'` row is paused, and skipping `subscription_check` while the `'*'` row
  is paused (ADR-0008 row 20). It sets a fresh `lease_token`, `lease_until = now + 60 s` and
  `attempt_started = false` without charging an attempt, then checks the version-stable envelope
  and requires a body field. A malformed envelope or absent body takes precedence over an exhausted
  attempt budget; an already exhausted job is marked dead before job-specific body parsing.
- Before dispatch, `activate` locks the reservation and checks its id, token, running status,
  unstarted marker and lease against the Clock sampled after the lock, and the worker `AbortSignal`
  (not a run cancellation-intent lookup). It sets the marker and increments `attempts` atomically
  once; the worker invokes the handler only after commit and a drain and deadline recheck. An
  unstarted expired reservation is reclaimable without charge.
  Activation counts a committed charge, not proof of handler execution: a crash, unknown commit,
  drain or deadline after commit can still consume an attempt before invocation (ADR-0001).
- `complete`, `fail`, `release` and `reschedule` are fenced by `lease_token`; the result transaction
  calls `complete` first. `fail` keeps an activated attempt and backs off (or uses an explicit
  `runAt`); `release` and `reschedule` refund only an activated attempt and clear the marker.
- Backoff for kinds that do not send is `min(15 min, 5 s * 2^(attempts - 1))` with full jitter, which
  spreads 10 attempts over about 36 minutes at most. Releases and throttles use `reschedule`, which refunds an activated attempt. The budget counts committed activations; a crash or lost acknowledgement can consume one before the handler runs (ADR-0008 row 10). Send-kind backoff is ADR-0005's.
- Heartbeat every 20 s while an activated job runs, for at most 5 min wall time; it locks the row,
  samples time after locking, and renews only an activated, unexpired lease when its worker signal
  has not been aborted. Adapter HTTP timeout is 10 s (ADR-0001).
- Poll immediately while work is found; back off from 250 ms to 2 s when idle.
- A send kind registers `onDead`, which runs in the transaction that marks the job `dead`; its
  post-commit callbacks run only after the outer transaction commits. It settles the step from its
  latest attempt, found by `send_key` = the job's `dedupe_key` (ADR-0001,
  ADR-0008 row 14). A latest attempt `unknown` records the step `unknown`, treated as delivered with
  ADR-0005's alert: a DM step advances the run, and a prompt sets `prompt_sent_at` and starts its
  timeout. No attempt or a known failure ends the wait, if any, and the run `failed` with `send_failed`
  (ADR-0001, ADR-0002, ADR-0005, ADR-0008 row 1). A `reply_comment` step always ends `unknown` and
  the run continues to its private reply (ADR-0001, ADR-0005). `execute_step`'s `onDead` learns the step type by reading `type` from the pinned
  version's stored definition through a raw jsonb path (by `automation_version_id` and cursor), not
  through the strict parser, which fails on exactly the dead-after-cap path (ADR-0008 row 15,
  ADR-0003). A null or unknown `type` is treated as not `reply_comment`: the run fails
  `send_failed` and the read is logged at `error`. Every later `schemaVersion` keeps `steps[].type`
  at the same path, so ADR-0003's upcasters never move it (ADR-0008 row 15). `retryDead` refuses
  every send kind; on any other kind it resets the same row to `queued` with `attempts = 0` and
  clears `first_released_at`, `last_error` and `finished_at`, so the unique key never blocks a
  retry (ADR-0001).
- `complete` and the transition to `dead` write `finished_at` from the Clock (ADR-0001, ADR-0008
  row 21).
- CAS updates assume READ COMMITTED, the Postgres default (ADR-0001).
- Payloads carry `payload_v`. After claim checks the envelope and body presence, the runner uses
  Zod to validate known kind/version bodies before handler dispatch. An invalid body, missing handler,
  unknown kind or version takes the compatibility release and 24-hour cap path when the reservation
  was not already exhausted. A handler accepts the current and previous version, and a breaking
  change, a dedupe-key format change included, is a new `kind` (ADR-0001).
- `cancel_runs` is cursorless: each pass selects up to 100 active runs of the version whose
  `creation_seq <= cutoff_seq` and continues through `reschedule` on the same row and key; a pass
  that cancels nothing while covered runs remain calls `fail`. The durable intent blocks covered
  promotion and send preparation serialized after it commits. A send prepared before that commit
  may still reach the platform afterward and cannot be recalled (ADR-0001, ADR-0003, ADR-0008 row 7).

Maintenance scheduling (ADR-0008 row 12): there is no leader. Each worker runs a ticker every 60 s
in `worker/maintenance/`. When the Clock enters a new UTC day it enqueues `retention_sweep`
(`sweep:<day>`). When it enters a new 15-minute bucket it enqueues `subscription_check`
(`subcheck:<account_id>:<bucket>`) for every account with `send_state = 'active'`, never `'*'`,
through one `jobs/enqueueMany(trx, jobs)` call: ADR-0001's multi-row `INSERT ... ORDER BY
dedupe_key ON CONFLICT (dedupe_key) DO NOTHING` over a job list, one job per active account, with
`run_at` spread inside the bucket by a hash of the account id (ADR-0008 rows 12, 22, ADR-0001
port). That job list is bound like ingest's rows, so it shares the 65,535 bind-parameter ceiling
of premise U34; how `jobs/enqueueMany` binds its rows is a build choice. Accounts that are
`reauth_required`, abuse-paused or `offboarded` are not checked (ADR-0008 rows 12, 20, ADR-0005).
The `retention_sweep` handler deletes jobs through `jobs/purge` and the sampler reads
`jobs/queueHealth` and `jobs/subscriptionHealth`; `worker/maintenance/` never queries `jobs`
directly (ADR-0001, ADR-0008 row 22). ADR-0001's unique
dedupe keys turn N tickers, and a restart that enqueues the current bucket again, into one job per
key; the fixed `dedupe_key` order makes the tickers take key locks in the same order, and a tick
that fails anyway logs a `warn` and is repeated on the next tick. A sweep pass stops after 4 minutes of work and
continues with `reschedule(trx, token, $now)` on the same row and key, so it never reaches the
5-minute abort (ADR-0008 row 12, ADR-0001 `reschedule`, whose consumers include `retention_sweep`).

### Reference flow

Automation (ADR-0003 definition shape): trigger `comment.keyword` on all posts, keyword `pricing`,
whole-word match; steps `ack` (`reply_comment` "Sent you a DM!"), `ask` (`collect_input`, prompt
"What's your email?", validator `email`, `saveAs: "email"`, `maxRetries` 2, `timeout` 24h,
`onTimeout` and `onInvalidExhausted` `end`), `link` (`send_message` with the link). Publish runs two
passes: a Zod shape pass (known types, unique step ids, required fields, `collect_input.timeout` at
most 72 h) and a semantic pass, in which every `{{var}}` is defined by an earlier step's `saveAs`, no
step is unreachable, and the messaging-state walk holds; a rejected definition returns the failing
pass and step id (ADR-0003). Publish accepts this one: the messaging-state walk goes `no_dm` -> (prompt as private reply) `awaiting_reply` -> (answer)
`in_window` -> (link DM) (ADR-0003).

Transactions are labelled T1..T10. "Claim" is ADR-0001's claim statement; every worker transaction
listed as a result transaction starts with the fenced `complete`/`fail`/`reschedule` (ADR-0001).

1. **Comment arrives.** Meta POSTs a webhook. The api verifies `X-Hub-Signature-256` with
   `timingSafeEqual` (bad signature: 401) and splits the batch into events (ADR-0007 row 8,
   ADR-0004). **T1** (api, ingest pool, `statement_timeout` 2 s): one multi-row CTE for the whole
   request inserts its `inbox_events` rows, here the comment's (`event_kind = 'comment'`, `event_at`
   from the comment `timestamp`, Clock `received_at`, `sender_id`, the item as `payload`; ADR-0008
   row 5), and enqueues one `process_inbox` (`inbox:<id>`) per row (ADR-0008 row 16). An item that
   fails decoding would be written in the same statement as an `other` row with `decode_error`
   (ADR-0008 row 16). The api answers 200 (ADR-0001, ADR-0004). A
   redelivery hits `UNIQUE (platform, external_id)` and enqueues nothing (ADR-0003, ADR-0001).
2. **Routing.** A worker claims `process_inbox` (priority 0). **T2**: the router drops events with
   `self_ig_scoped_id` and stores valid decoded `is_echo` events with a text field in
   `outbound_echoes` only; an empty text string is stored, an absent text field is skipped, and a
   malformed decoded payload throws (ADR-0005). For a comment of a `paused_abuse`,
   `reauth_required` or `offboarded` account it records `account_inactive` (ADR-0005). Otherwise
   it strict-parses every enabled automation of the account (a parse failure
   reschedules the whole job by 5 min with an alert), normalizes comment and keywords (NFKC,
   lower-case) and matches whole words with Unicode-aware lookarounds, falling back to substring
   match for a keyword with a character from a script written without spaces (Han, Hiragana,
   Katakana, Thai, Lao, Khmer, Myanmar); the winner is the most
   specific scope, then higher `priority`, then oldest `created_at`, then lowest `id`; losers are not
   run (ADR-0003). It reads the winner `FOR SHARE` (disabled: `disabled`), resolves `from.id`
   through `contact_aliases`, and inserts the run `active` with `trigger_key`, `once_key`,
   `trigger_author_id`, `trigger_comment_at`, the pinned version and the alias-resolved
   `contact_igsid`, `ON CONFLICT DO NOTHING` (conflict: `deduped`, no fall-through) (ADR-0003,
   ADR-0002), plus the trigger columns `platform`, `account_id`, `trigger_comment_id`,
   `trigger_parent_comment_id` and `post_id` (ADR-0008 rows 1-2). It enqueues `execute_step`
   (`step:<run_id>:<cursor_seq>`, with `account_id`), sets `routing_outcome = 'started'` and
   `routed_at`, and completes the job (ADR-0003, ADR-0001, ADR-0008 row 5).
3. **Public reply (`ack`).** A worker claims `execute_step`. **T3a** (pre-send): window check
   (`reply_comment` older than 24 h since the trigger comment is dropped `expired`), the pause
   re-check and a `send_tokens` token in one statement, then insert `step_executions(status =
   'in_flight', send_key = 'step:<run_id>:<cursor_seq>')` and commit (ADR-0005, ADR-0008 row 14). The adapter posts the reply to the trigger comment.
   **T3b** (result): `complete`, row `succeeded` with the new comment id, run CAS to `ask`,
   enqueue `execute_step` for `ask` (ADR-0005, ADR-0001). An ambiguous outcome is reconciled by
   reading the comment's replies 30 s later and is never resent; without evidence, or if the job
   dies, the step ends `unknown` and the run continues (ADR-0005, ADR-0001 amendment).
4. **Open the wait (`ask`).** A worker claims `execute_step` for `ask`. **T4**: resolve the key
   through `contact_aliases`, take `pg_advisory_xact_lock(hash(platform, account, key))`, re-read
   the alias; the user has no open wait, so insert the wait `open` with `prompt_kind =
   'private_reply'` (this is the run's first DM-sending step), set `opened_at` and
   `runs.contact_igsid`, enqueue `send_prompt` (`prompt:<wait_id>`, with `account_id`) to run now,
   and complete the step job; the cursor stays on `ask` (ADR-0002, ADR-0005). Had the user already
   held an open wait, the new one would be inserted `queued` (or `expired` / `queue_full` with three
   already queued) (ADR-0002).
5. **Private-reply prompt.** A worker claims `send_prompt`. **T5a** (pre-send): the wait is still
   `open`; the trigger comment is younger than 7 days; pause re-check and a `pr_tokens` token; insert
   the `in_flight` attempt with `channel = 'private_reply'` and `send_key = 'prompt:<wait_id>'`
   (ADR-0005, ADR-0008 row 14). The adapter sends the private
   reply addressed to the comment and gets `{recipient_id, message_id}` (G10). **T5b** (result,
   purpose `prompt`): `complete`; attempt `succeeded` with the `mid` and `recipient_igsid`; if
   `recipient_id` differs from the wait's key, the rebind runs here: lock old and new key in sorted
   order, re-key every `open`/`queued` wait of the old key and their runs, insert the alias, enqueue
   `reroute_unmatched` (ADR-0002). Then set `prompt_sent_at`, `timeout_at = prompt_sent_at + 24 h`,
   and enqueue `wait_timeout` (`timeout:<wait_id>`) at `timeout_at`. The cursor stays (ADR-0005,
   ADR-0002). The echo of this DM later arrives as a webhook and lands in `outbound_echoes` through
   steps 1-2 (ADR-0005).
6. **The user answers.** The DM webhook goes through **T6** exactly as step 1.
7. **DM routing.** A worker claims `process_inbox`. **T7**: upsert `contacts.last_inbound_at` under
   `sender.id` with `greatest`, so an out-of-order DM cannot move it back (ADR-0008 row 4); lock `sender.id`'s key; find the open wait; accept the DM because its Meta timestamp
   is at or after the earliest prompt attempt's `started_at` minus 5 s; validate it with `email`
   (trim, lower-case domain, Zod email check) (ADR-0002, ADR-0007 row 13). Valid: the closer in
   `waits/` sets the wait `satisfied` with `end_reason = 'answered'`, writes the email into
   `runs.context.email`, CASes the run to `link`, enqueues `execute_step`, and promotes the oldest
   live queued wait of that user, if any; `routing_outcome = 'answered'` and `routed_at`; complete
   (ADR-0002, ADR-0008 row 5). An
   invalid answer instead increments `invalid_count` and enqueues `send_retry_prompt`
   (`retry:<wait_id>:<invalid_count>`), recorded `invalid`; at `maxRetries` the closer applies
   `onInvalidExhausted` with `invalid_exhausted` (ADR-0002, ADR-0003).
8. **Link DM (`link`).** A worker claims `execute_step`. **T8a**: `contacts.last_inbound_at` within
   24 h; pause re-check and a `send_tokens` token; `in_flight` attempt with `channel = 'dm'`
   (ADR-0005). The adapter sends the DM to `runs.contact_igsid` with `{{email}}` substituted as plain
   text (ADR-0002, ADR-0007 row 12). **T8b**: `complete`, attempt `succeeded`, run CAS past the last
   step, so the run becomes `ended` with `end_reason = 'completed'` and `ended_at` set in the same
   CAS (ADR-0005, ADR-0001, ADR-0008 rows 1, 3). An ambiguous outcome is reconciled 60 s later against
   `outbound_echoes`, then resent at most once (ADR-0005). If the job dies with its latest attempt
   `unknown`, `onDead` treats the DM as delivered and the run still ends `completed`; with no attempt
   or a known failure the run ends `failed` with `send_failed` (ADR-0001, ADR-0005, ADR-0008 row 1).
9. **Echoes.** The echoes of the prompt and the link arrive (steps 1-2) and are stored in
   `outbound_echoes`; they never touch waits, `unmatched` rows or `last_inbound_at` (ADR-0005,
   ADR-0002).
10. **Timeout job fires.** At `timeout_at` a worker claims `wait_timeout`. **T10**: the closer's CAS
    `open -> timed_out` matches no row because the wait is `satisfied`; the job completes as a
    no-op (ADR-0002, ADR-0001). Had the user not answered, the CAS would win: wait `timed_out`, run
    `ended` with `end_reason = 'timed_out'` through `onTimeout: end`, next queued wait promoted
    (ADR-0002, ADR-0003, ADR-0008 row 1).

```
 Meta                 api                      Postgres                          worker
  | comment webhook    |                          |                                 |
  |------------------->| HMAC, split              |                                 |
  |                    |--T1 CTE----------------->| inbox_events + process_inbox    |
  |<-------- 200 ------|                          |                                 |
  |                    |                          |<-------- claim process_inbox ---|
  |                    |                          |<-- T2 run insert, outcome,      |
  |                    |                          |       execute_step(ack) --------|
  |                    |                          |<-------- claim execute_step ----|
  |                    |                          |<-- T3a in_flight, send token ---|
  |<---------------------------------------------- reply to comment ----------------|
  |------------------------------------------------ {id} -------------------------->|
  |                    |                          |<-- T3b succeeded, cursor->ask,  |
  |                    |                          |       execute_step(ask) --------|
  |                    |                          |<-------- claim execute_step ----|
  |                    |                          |<-- T4 lock key, wait open,      |
  |                    |                          |       send_prompt --------------|
  |                    |                          |<-------- claim send_prompt -----|
  |                    |                          |<-- T5a in_flight, pr token -----|
  |<---------------------------------------------- private reply (comment_id) ------|
  |------------------------------------------------ {recipient_id, mid} ----------->|
  |                    |                          |<-- T5b rebind?, prompt_sent_at, |
  |                    |                          |       wait_timeout(+24h) -------|
  | DM "me@x.com"      |                          |                                 |
  |------------------->|--T6 CTE----------------->| inbox_events + process_inbox    |
  |<-------- 200 ------|                          |<-------- claim process_inbox ---|
  |                    |                          |<-- T7 lock sender, closer:      |
  |                    |                          |       satisfied, context.email, |
  |                    |                          |       cursor->link, promote ----|
  |                    |                          |<-------- claim execute_step ----|
  |                    |                          |<-- T8a in_flight, send token ---|
  |<---------------------------------------------- DM with link --------------------|
  |------------------------------------------------ {recipient_id, mid} ----------->|
  |                    |                          |<-- T8b succeeded, run ends -----|
  | echo webhooks      |                          |                                 |
  |------------------->|--CTE-------------------->|  (router -> outbound_echoes)    |
  |                    |                          |   ... at timeout_at ...         |
  |                    |                          |<-------- claim wait_timeout ----|
  |                    |                          |<-- T10 CAS open->timed_out:     |
  |                    |                          |        0 rows, no-op -----------|
```

### Channel and purpose

The engine picks the channel by position: the first DM-sending step of a run goes out as the private
reply to the trigger comment, later ones as in-window DMs (ADR-0005, ADR-0003). The result
transaction branches on purpose: `prompt` (`send_prompt`) sets `prompt_sent_at` and enqueues
`wait_timeout`; `retry_prompt` (`send_retry_prompt`) only records the send and never restarts the
timeout; `step` advances the cursor (ADR-0005, ADR-0002).

## State machines

### Wait (ADR-0002)

```
 collect_input (under the user lock)
   |-- slot free ------------------------------------------> open
   |-- slot taken, < 3 queued ------------------> queued
   '-- slot taken, 3 queued --> expired (queue_full)

 queued --promotion, guard passes (send_prompt at now + 30 s)--> open
 queued --promotion, guard fails-----------------------------> expired (window_guard)
 queued --cancel_runs----------------------------------------> cancelled (cancelled)

 open --valid answer---------------------------------> satisfied (answered)
 open --wait_timeout at timeout_at-------------------> timed_out (timed_out)
 open --invalid answers past maxRetries--------------> expired (invalid_exhausted)
 open --prompt/retry send terminal failure, or its
        job dead with no attempt or a known failure--> expired (send_failed | window_closed)
 open --prompt/retry job dead, latest attempt
        unknown (treated as delivered)---------------> open (a prompt sets prompt_sent_at
                                                         and starts its timeout)
 open --cancel_runs----------------------------------> cancelled (cancelled)

 Every close goes through the closer in waits/: one transaction under the user lock that
 sets status and end_reason, ends or advances the run, and promotes the next queued wait.
 A closer or job that finds the wait already closed does nothing.
```

The two dead-job arrows are `onDead` settling the step from its latest attempt (ADR-0001, ADR-0005).
`collect_input.timeout` is at most 72 h, and publish rejects a larger one: a wait holds the user's
only open slot, so an unbounded timeout would block every later automation for that user; a queued
`dm` prompt is further bounded by its 24 h guard (ADR-0003). A run's own later `collect_input`
queues behind other runs' waits like any other, so one user's conversations with two automations
interleave, and a mid-conversation `dm` prompt that waits past 24 h ends `expired` (ADR-0002).
`policy_migration` is the `end_reason` when a clash-policy change ends waits instead of promoting
them (ADR-0002). An open wait whose prompt is unsent because the account is paused stays `open`
until the send-time guard ends it; `prompt_send_lag` fires after 1 h (ADR-0002).

### Run (ADR-0001, ADR-0002, ADR-0003, ADR-0005, ADR-0008 rows 1, 3)

The run is a cursor over the pinned step list (ADR-0003). `runs.status` is one of `active`, `ended`,
`failed`, `cancelled`, and `end_reason` says why a run stopped (ADR-0008 row 1). `active` covers every
live position, including a run whose wait is `open` or `queued`; whether it waits is read from the
wait row (ADR-0008 row 1).

```
 routing 'started' --insert--> active (cursor at the first step, end_reason and ended_at null)

 active --step send succeeded / answer accepted--> active (cursor + 1, cursor_seq + 1, version + 1)
 active --collect_input opens or queues a wait---> active (cursor stays on the step)
 active --reply_comment unknown or expired,
          or its execute_step job dead------------> active (run continues; status and reason untouched)
 active --send-kind job dead via onDead, latest
          attempt unknown (treated as delivered)--> active (DM step: cursor + 1; prompt: timeout starts)
 active --cursor moves past the last step--------> ended (completed)
 active --wait ends via onTimeout / onInvalidExhausted = end
          --> ended (timed_out | invalid_exhausted | queue_full | window_guard | policy_migration)
 active --terminal send failure, or a send-kind job dead via onDead
          with no attempt or a known failure as its latest attempt
          (incl. collect_input's execute_step)----> failed (send_failed | window_closed)
 active --cancel_runs----------------------------> cancelled (cancelled)
```

A terminal arrow writes `status`, `end_reason` and `ended_at` in one CAS; a table `CHECK` pairs each
status with its allowed reasons, and another keeps `ended_at` null exactly while the run is `active`
(ADR-0008 rows 1, 3). The `reply_comment` arrow follows the ADR-0001 amendment and ADR-0005; the
other two dead-job arrows follow ADR-0001's `onDead`, which reads the latest attempt by `send_key`
(ADR-0005, ADR-0008 rows 1, 14).

Every arrow is a CAS on `runs.version`; a loser is a no-op (ADR-0001). Jobs of a cancelled run are
no-ops, and a cancelled or ended run keeps its `once_key` (ADR-0003).

## Reliability and concurrency

Each line is "situation -> mechanism".

**Webhooks**

- Meta redelivers an event, or two batches overlap -> `UNIQUE (platform, external_id)` on
  `inbox_events`; the ingest CTE enqueues nothing new (ADR-0001, ADR-0003). No ADR fixes the order
  in which one ingest statement inserts its rows (ADR-0001 orders only `enqueueMany`, by
  `dedupe_key`), so two overlapping batches in opposite order can deadlock; Postgres aborts one
  request with 40P01 and Meta redelivers it (premise U35).
- Ad post produces duplicate comment webhooks with distinct deliveries -> `runs.trigger_key`
  (`ig:comment:<comment_id>`) `ON CONFLICT DO NOTHING`, recorded `deduped` (ADR-0003).
- The same DM `mid` arrives twice -> one `inbox_events` row; the run resumes once (ADR-0002).
- Batch with many entries -> one row and one `process_inbox` job per event (ADR-0004), all written
  by one statement per request, so the ack bound holds per request (ADR-0008 row 16). G6 caps
  entries, not events: events per request are at most entries times items per entry, and each
  entry's `changes[]` or `messaging[]` can hold several. Whether that statement stays under the
  2 s `statement_timeout` and Postgres's 65,535 bind-parameter cap depends on how the CTE binds its
  rows, which no ADR states (premise U34).
- One item in a request fails decoding -> it is stored in the same statement as `event_kind =
  'other'` with its raw item as `payload`, a `decode_error` and the hashed `external_id`; the valid
  items ingest normally, the request acks 2xx, the router marks the row routed with no run, and
  `inbox_decode_errors_total` alerts on any increase. Decoding checks every value a column
  constraint checks, so a decoded item cannot fail a constraint (ADR-0008 row 16). A failure of the
  statement itself (timeout, parameter cap, deadlock) still fails every entry of the request, which
  can span accounts, and Meta redelivers the same batch (G6, G7; premises U34, U35).
- An item holds `\u0000`, which Postgres `jsonb` rejects -> ingest strips it from every stored
  payload, decoded or not, and counts each stripped item in `inbox_nul_stripped_total`, which has no
  alert and is for the dashboard only (ADR-0008 row 16 and metric map).
- The undecodable item lacks the fields its own row needs -> the fallback row always inserts:
  `event_at` falls back to `received_at`, `account_id` is null when `entry.id` is unreadable, and
  the same `\u0000` stripping applies to it, noted in `decode_error` (ADR-0008 rows 5, 16).
- A decoder bug is fixed after such items were acked -> the 2xx gave up Meta's redelivery of those
  items, so the stored raw `payload` is their only copy. An operator re-decode script inserts each
  decoded item as a new `inbox_events` row under its real `external_id`, with its own
  `process_inbox` job, and keeps the original row. A replay helps only inside the platform windows
  (7 days for a private reply, G9; 24 h for a comment reply) and the 30-day `inbox_events` retention
  (ADR-0008 row 16, ADR-0001).
- DM arrives before its prompt's send result is recorded -> the wait is `open` before the prompt
  is sent (T4 precedes T5), and the DM is accepted by the timestamp rule (ADR-0002).
- DM sent before the prompt's first attempt started (a follow-up to an earlier question) -> stored
  `unmatched`, not credited (ADR-0002).
- DM arrives on the real IGSID while the wait is still on a provisional `from.id` key -> stored
  `unmatched`; the rebind enqueues `reroute_unmatched`, which replays such DMs at or after the
  prompt's accepted time, in Meta timestamp order, through the normal inbound path. It validates
  first and sends at most one retry prompt, and only if no replayed DM is valid; the first valid one
  wins (ADR-0002).
- Echo arrives before the job that needs it -> the reconcile read filters on `sent_at >= started_at
  - 5 s`, so an early echo counts (ADR-0005).
- DM edit -> `message_edit` is logged and ignored (ADR-0002).
- Read receipt, reaction or edit referencing an existing `mid` -> its `external_id` is
  `<event_kind>:<sha256 of the item>`, so it never collides with that message's row under
  `UNIQUE (platform, external_id)` (ADR-0008 row 5).
- DMs from one user arrive out of order -> the `contacts` upsert keeps
  `greatest(last_inbound_at)`, so the 24 h guard's reference never moves back (ADR-0008 row 4).
- Forged webhook -> HMAC check on the raw body, 401 (ADR-0007 row 8).

**Waits and runs**

- User replies as the timeout fires -> both go through the closer under the user lock with CAS
  `WHERE status = 'open'`; exactly one terminal state, the other is a no-op (ADR-0001, ADR-0002).
- Two automations on different posts ask one user -> the second wait is `queued`, promoted FIFO when
  the first closes, with a 30 s quiet period before its prompt; at most 3 queued (ADR-0002). The
  accepted cost: the second prompt can wait up to 3 x (72 h + prompt lag), about 72 h at the default
  timeout, while its public "Sent you a DM!" reply is already posted; a private-reply prompt is
  further bounded by the 7-day guard (ADR-0002).
- Two automations match one comment -> one winner by scope, `priority`, `created_at`, `id`; the rest
  recorded `shadowed` (ADR-0003).
- One user comments twice on one post -> `once_key` blocks the second run, recorded `deduped`
  (ADR-0003).
- Two workers advance the same run -> `runs.version` CAS; one wins (ADR-0001).
- `from.id` differs from the messaging IGSID -> rebind from `recipient_id`, alias row, re-key of the
  user's open and queued waits (ADR-0002).
- The alias insert meets a different `igsid` already stored for that `comment_author_id` -> the
  stored one is kept, `wait_unbound` is counted with an alert, and the result transaction does not
  raise (ADR-0002).
- Rebind target already holds an open wait -> no alias, no re-key; the wait times out on its old key;
  `wait_unbound` and an alert (ADR-0002).
- Lock ordering -> the rebind takes the two user locks in sorted order; `cancel_runs` holds one user
  lock per transaction, so they cannot deadlock (ADR-0002, ADR-0003).
- Serialization failure (SQLSTATE 40001) -> treated as a lost CAS (ADR-0001).
- Customer edits an automation while runs wait -> runs keep their pinned version (ADR-0003).
- Disable races with routing -> run creation reads the automation `FOR SHARE`; disable takes the row
  lock (ADR-0003).
- Disable with cancel over many runs -> cursorless `cancel_runs` passes of up to 100 runs, continued
  through `reschedule` on the same row and key (ADR-0003, ADR-0001).

**Jobs and crashes**

- Crash between a state change and its follow-up job -> impossible by construction: both commit in
  one transaction (ADR-0001).
- Two workers claim one job -> `SKIP LOCKED` plus lease; an expired lease is reclaimed (ADR-0001).
- A worker stalls past its lease -> fenced writes affect 0 rows and roll back; a heartbeat that
  returns 0 rows aborts the job. An adapter can still be invoked with an aborted signal; its contract
  rejects before a not-yet-started write, while an in-flight write cannot be retracted. A handler
  past 5 min is aborted (ADR-0001).
- Poison job or crash loop -> committed activations increment `attempts`, so an exhausted job reaches
  `dead`; a send kind's `onDead` settles the step from its latest attempt: `unknown` is treated as delivered and the
  run continues, no attempt or a known failure ends the wait and run `send_failed`, and a
  `reply_comment` step always ends `unknown` while the run continues (ADR-0001, ADR-0005, ADR-0008
  row 1).
- A job that does not send fails -> up to 10 attempts (`subscription_check` 3) with capped
  exponential backoff and full jitter; repeats are CAS no-ops (ADR-0008 row 10).
- A `wait_timeout` job goes `dead` -> the wait stays `open`, the user's slot stays held, and
  ADR-0002 promotion stalls for that user's queued waits until an operator runs `retryDead`
  (ADR-0008 row 10, ADR-0002).
- A `process_inbox` job goes `dead` -> it is the record of the dropped comment (ADR-0003), and
  `retryDead` routes it only while its `inbox_events` row exists: rows are deleted 30 days after
  `received_at` whatever `routed_at` says, so a later retry routes nothing (ADR-0001).
- `subscription_check` fails across an outage of Graph or the existing integration -> up to one
  dead row per account per 15-minute bucket; those rows are purged 7 days after `finished_at`, left
  out of the customer `listDead` and excluded from the any-increase dead-job alert (ADR-0001,
  ADR-0008 rows 13, 21). The signal is the age of the last success instead. The sampler exports
  `subscription_last_ok_timestamp_seconds{account_id}`, the `max(finished_at)` of the account's
  retained `done` checks from `jobs/subscriptionHealth`, or 0 when none is retained (a new account,
  or one failing for over 7 days). The rule computes the age: `time() - max by (account_id)
  (subscription_last_ok_timestamp_seconds) > 3600` for 45 min, `unless on() (app_sends_paused ==
  1)`, so it stays quiet while the `'*'` row is paused. Because the age is computed in the rule, it
  keeps rising even if the sampler stops (ADR-0008 rows 9, 20 and metric map).
- Which accounts the subscription signal covers -> only accounts with `send_state = 'active'` are
  checked and reported; a `reauth_required` or abuse-paused account has no series and keeps
  ADR-0005's own alert (ADR-0008 rows 12, 20, ADR-0001 `subscriptionHealth`, ADR-0005). An
  `offboarded` account has no series either (ADR-0008 row 20, ADR-0005).
- The worker fleet is down, or its sampler is stalled (a leaked or hung connection in the pool of 5,
  which has no checkout timeout, blocks claims and the sampler together while `/healthz` still
  passes) -> each sampler pass sets `sampler_last_run_timestamp_seconds`, and scrape targets carry a
  `role` label. One alert fires when `time() - max(sampler_last_run_timestamp_seconds)` stays above
  120 s for 2 min; another fires on `absent(up{role="worker"} == 1)` for 2 min, when no worker is
  scraped at all. Every other database-derived alert depends on these two (ADR-0008 row 9 and
  metric map, ADR-0004, ADR-0006).
- N worker replicas produce the same maintenance job -> the leaderless ticker relies on the unique
  dedupe keys, and its one `enqueueMany` insert, ordered by `dedupe_key`, keeps the tickers from
  deadlocking each other (ADR-0008 row 12, ADR-0001).
- Dead job that belongs to no account (`retention_sweep`) -> not reachable through the management
  routes; an operator script that calls `jobs/retryDead` retries it, permanently (ADR-0001, ADR-0008). Dead `subscription_check` rows carry an `account_id` but are also outside the
  routes, because `listDead` excludes them; that is harmless, since they are purged and the next
  bucket checks again (ADR-0001, ADR-0008 row 13).
- Unknown job kind or `payload_v` during a rolling deploy -> if not already exhausted, released
  with `reschedule(+5 min)` and `dead` with `unknown_payload_v` after 24 h; an already exhausted
  reservation is dead-marked at claim (ADR-0001).
- A pinned definition fails strict re-parse on an older worker -> rescheduled +5 min with an alert
  under the same 24 h cap; the run is not failed (ADR-0003).

**Sends**

- Worker crashes after the request left -> the reclaiming claim finds an `in_flight` row with no
  result: ambiguous (ADR-0005). The job reconciles only its own latest `unknown` attempt, found by
  `send_key` = its `dedupe_key` (ADR-0005, ADR-0008 row 14).
- Ambiguous `reply_comment` (reset after write, read timeout, code 1 or 2) -> read the top-level
  comment's replies at +30 s; evidence: `succeeded`; none: `unknown`, never resent, run continues
  (ADR-0005).
- Ambiguous private reply -> resend once on the next claim; an "already replied" answer is
  `already_done` and counts as sent, with the IGSID left provisional (ADR-0005, ADR-0002).
- Ambiguous `send_message` or retry prompt -> match an unclaimed echo for this contact and text hash
  at +60 s; none: one resend; after that `unknown` treated as delivered with an alert (ADR-0005).
- A retry prompt starts while the prompt's attempt is still `unknown` -> each job reconciles by its
  own `send_key`, so neither touches the other's attempt; the per-step cap of two sends still counts
  by step (ADR-0005, ADR-0008 row 14).
- A step reaches the user at most twice; the chain is capped by `max_attempts` 5 (ADR-0005).
- A send job dies for another reason (crash loop, cap) -> `onDead` applies the same rule as the
  reconcile chain: a latest attempt `unknown`, found by `send_key`, is treated as delivered with
  ADR-0005's alert, and only no attempt or a known failure ends the wait and run (ADR-0005,
  ADR-0001, ADR-0008 rows 1, 14).
- Connection refused or DNS failure before write -> `retryable`, exponential backoff with full
  jitter (ADR-0005).
- Meta answers with an error code -> ADR-0005's map: 190 is `permanent` and also sets the account
  `reauth_required` with an alert, which is how an account enters that state; any other unknown 4xx
  is `permanent` and surfaced; 10/2534022, 10/2018278 and 10/2018108 are `window_closed`, not
  retried, and end the run `failed`; 551 and 100/2534025 are `permanent` unless they answer a
  private-reply retry after an ambiguous attempt, where "already replied" text makes them
  `already_done` (ADR-0005).

**Pacing and pauses**

- Burst of comments on a viral post -> per-account `pr_tokens` (20, 700/h) and `send_tokens`
  (10, 2/s) taken atomically across replicas; no token reschedules without counting an attempt
  (ADR-0005). Extra replicas raise throughput across accounts, never within one (ADR-0004).
- Throttle code (32, 613 rate subcodes, 80002, 80006, 17) or usage header at 90% -> account
  `sends_paused_until`; codes 4 and 341 pause every account through the `'*'` row (ADR-0005).
- Abuse warning (613/2018338, unknown 613 subcode, 368) -> `paused_abuse`, all account sends stop
  until a human resumes; 613/1996 pauses 15 min, then half rate for 24 h, a second one within 24 h
  escalates (ADR-0005).
- A job claimed before a pause -> send-time re-check inside the token statement; it does not call
  Meta (ADR-0005).
- A paused account, or every account while the `'*'` row is paused -> the claim also skips
  non-sending `execute_step` jobs, `execute_step` being a send kind; for `collect_input` that means
  waits do not open and slots stay held until the pause ends (ADR-0001 claim guard, ADR-0005).
- An app-wide `'*'` pause (codes 4, 341) -> the claim also skips `subscription_check`, although it
  is not a send kind, so maintenance makes no Graph call during an app-wide throttle; the
  subscription-health alert is suppressed while `app_sends_paused == 1` (ADR-0001 claim, ADR-0008
  row 20 and metric map). A per-account throttle does not skip it: one read per 15 min, and the
  subscription stays watched while sends wait (ADR-0008 row 20). The checks' own read volume, 4 per
  active account per hour, is premise U36.
- The `'*'` pause lifts -> during the pause the ticker kept enqueueing one check per active account
  per bucket and the claim skipped them all. No ADR coalesces the stale buckets, so up to N x
  (pause length / 15 min) checks become claimable together, at priority 3 behind any send backlog,
  and they draw on the app-level budget whose code 4 caused the pause (ADR-0008 rows 12, 20,
  ADR-0001 claim; premise U36).
- A pause outlasts a window -> the send-time guard ends the send `window_closed` or `expired`;
  recorded, not retried (ADR-0005).
- Resume -> both buckets start at 0 with half rate for 24 h (ADR-0005).
- A customer leaves -> `POST /account/offboard` sets `send_state = offboarded` and disables every
  automation of the account with `cancel_in_flight` in one transaction; the claim does not skip the
  account, so the cancelled runs' jobs drain as no-ops; comments are recorded `account_inactive`,
  checks stop, and rows are kept. Resume makes it `active` with every automation still disabled
  (ADR-0005, ADR-0003, ADR-0008 rows 13, 20).
- Send backlog vs routing -> claim priority puts `process_inbox` and timeouts ahead of sends
  (ADR-0004).

**Infrastructure**

- Graph API slow or down -> sends wait; the webhook route still answers 200 because the api never
  calls Meta and has its own pool (ADR-0004).
- Pool burst on the api -> `/readyz` makes no database call, so replicas are not all pulled at once
  (ADR-0004, ADR-0007 row 10).
- Postgres outage -> intake and execution stop together; Meta retries, but may unsubscribe after
  about 1 h (G7); `subscription_check` resubscribes afterwards and alerts fire (ADR-0004),
  delivered through the scrape and Alertmanager path of ADR-0008 row 9 (`db_up == 0`); an active
  account whose checks keep failing afterwards raises the subscription-age alert computed from
  `subscription_last_ok_timestamp_seconds` (ADR-0008 row 20 and metric map).
- Host clock drift -> NTP keeps replicas within 1 s (premise U23); Meta-vs-our-time comparisons
  allow 5 s (ADR-0006), which assumes Meta's clock is within that margin of ours (premise U31).

## Platform constraints and window guards

| Constraint (given) | Mechanism |
|---|---|
| 200 within ~5 s; unsubscribe after ~1 h of failures (G7) | ingest is one multi-row CTE per webhook request under a 1 s checkout and 2 s statement timeout, ~3 s worst case per request (ADR-0004, ADR-0006, ADR-0008 row 16; events per request: premise U34); an undecodable item is stored, not fatal, so the request still acks 2xx (ADR-0008 row 16); `subscription_check` every 15 min per active account, with a per-account health alert (ADR-0004, ADR-0001, ADR-0008 rows 12, 20) |
| At-least-once, unordered, batched, no delivery id (G6) | one row per event, `UNIQUE (platform, external_id)`, `trigger_key`, timestamp rule on waits (ADR-0004, ADR-0003, ADR-0002) |
| Signed raw body (G8) | buffer parser in a webhook-only plugin scope, HMAC with `timingSafeEqual`, explicit `bodyLimit` (ADR-0006, ADR-0007 row 8, ADR-0004) |
| One private reply per comment, within 7 days (G9) | private reply only as a run's first DM; 7-day guard at send and at promotion (ADR-0005, ADR-0002) |
| Nothing more until the user replies; 24 h after the user's last message (G9) | publish-time messaging-state walk rejects a DM in `awaiting_reply` (ADR-0003); 24 h guard on `contacts.last_inbound_at` at send and at promotion (ADR-0005, ADR-0002); `onTimeout` can only be `end` in v1 (ADR-0003) |
| `recipient_id` is the IGSID, `from.id` equality unstated (G10) | rebind from `recipient_id`, alias table (ADR-0002) |
| No idempotency; code 1 may hide success (G11) | attempt rows and per-send ambiguity policy (ADR-0005) |
| Rate limits and BUC throttling (G12) | two token buckets, pause columns, `'*'` row (ADR-0005) |
| Echoes and self events (G13) | `outbound_echoes`; `self_ig_scoped_id` events dropped; echoes never update `last_inbound_at` (ADR-0005) |
| Reply to a reply attaches to the top-level comment (G14) | the reply read targets `trigger_parent_comment_id ?? trigger_comment_id` (ADR-0005, ADR-0008 row 2) |
| Human Agent tag is for manual replies (G16) | the 24 h guard applies to every in-window DM (ADR-0005) |

Window guards (ADR-0005; promotion side ADR-0002):

| Send | Guard | Reference time | On failure |
|---|---|---|---|
| private reply (first DM, incl. a promoted `private_reply` wait's prompt) | younger than 7 days | `runs.trigger_comment_at` (Meta time) | `window_closed`; at promotion `expired` / `window_guard` |
| in-window DM (later steps, `dm` prompts, retry prompts) | within 24 h | `contacts.last_inbound_at` (Meta time) | `window_closed`; at promotion `expired` / `window_guard` |
| `reply_comment` | within 24 h (product rule; no platform window) | `runs.trigger_comment_at` | `expired`, run continues |

Guards run before every attempt, retries and reschedules included, with the 5 s skew margin applied in
the stricter direction; a failed guard writes a `failed` attempt row and makes no Meta call
(ADR-0005, ADR-0006).

## Operations

**Deploy order** (ADR-0004, ADR-0001, ADR-0003, ADR-0006)

1. For the reservation/activation and cancellation-sequence cutover, stop and drain all old
   workers, run creators and cancellation producers and prevent their restart. Before running
   `migrateToLatest` on a pre-0004 database, resolve every queued, running and dead legacy
   `cancel_runs` job. Migrations run in one transaction: if 0005 rejects pending intents, 0004 and
   its new intent table also roll back. If 0004 is already applied, resolve its jobs and intents
   before 0005. Rehearse the run-sequence backfill and index creation because they can lock or
   rewrite `runs` (ADR-0001, ADR-0008 row 7).
2. Run `pnpm db:migrate` (`src/app/migrate.ts`). Migration 0002 backfills legacy running rows as
   started; 0004 validates legacy cancellation payloads and backfills their intents, while 0005
   requires the intent table empty before assigning sequences. The pre-deploy reader check uses
   `jobs/liveJobsOfVersion(kind, payloadV)` to reject removal while queued or running jobs remain.
3. Start only new-protocol workers after migration commits, verify health and queue progress, then
   deploy the api. Old and new claim protocols and old cancellation producers must not overlap
   after backfill. For ordinary future schema changes, retain expand-then-contract ordering and ship
   contract migrations one release later (ADR-0001, ADR-0003, ADR-0008 row 7).

Outside the coordinated cutover, surge is one replica per role, readiness probe period 5 s with failure
threshold 1, termination grace 30 s (ADR-0004). For rollback across this protocol cutover, first stop
and drain all new workers and assess outstanding leases and migration state; do not overlap old and
new claimers or restart old cancellation producers against the new barrier (ADR-0001, ADR-0008 row 7).
For ordinary compatible releases, rollback is api first, then worker, and a worker rollback should
stay under 24 h (ADR-0003): past 24 h the affected runs' jobs go `dead`, and `onDead` settles each
step from its latest attempt. With no attempt or a known failure it ends the run permanently
(`send_failed`); a latest attempt `unknown` is treated as delivered and the run continues; a
`reply_comment` step is recorded `unknown` with no send attempted, and the run continues (ADR-0001,
ADR-0005, ADR-0008 rows 1, 15). The ended runs keep their `once_key`, and none can be revived
because `retryDead` refuses send kinds (ADR-0003, ADR-0001). Payloads follow write-old, read-both, so the safe rollback target is one
release back (ADR-0001).

Ingress allow-list: only the webhook route is public. `/metrics`, `/readyz` and the `/v1` routes
share the api listener with it, so the ingress must expose the webhook path alone (ADR-0007 row 14,
ADR-0008 row 9).

**Drain** (ADR-0004, ADR-0001, ADR-0006)

- api: on SIGTERM flip `/readyz` to 503, wait one probe period (5 s), then `fastify.close()`, which
  refuses new requests and waits for in-flight ones.
- worker: stop dispatching and wait up to 25 s. A claim returning after drain starts remains
  unactivated and expires without charge; pending claims count against capacity. Unfinished activated
  jobs are reclaimed when their leases expire and take the ambiguous-send path if mid-send (ADR-0001).

**Retention** (`retention_sweep`, enqueued daily by the maintenance ticker, batches of 1000 rows per
statement, at most 4 minutes of work per pass before it continues through `reschedule`) (ADR-0001,
ADR-0006, ADR-0007 row 5, ADR-0008 rows 3, 5, 12)

| Data | Rule |
|---|---|
| `jobs` `done` | deleted 7 days after `finished_at` (not `created_at`), through `jobs/purge` and the `(finished_at)` index (ADR-0001, ADR-0006, ADR-0008 rows 7, 21, 22) |
| `jobs` `dead` | never purged, except `subscription_check`, deleted 7 days after `finished_at` by the same operation (ADR-0001, ADR-0008 rows 13, 21) |
| `outbound_echoes` | deleted 7 days after `sent_at`, through the `(sent_at)` index (ADR-0001, ADR-0008 row 7) |
| `inbox_events` | deleted 30 days after `received_at`, whatever `routed_at` says; replay inside that window is the recovery path for routing bugs, and it is also the horizon for retrying a dead `process_inbox` job (ADR-0001, ADR-0003) |
| `inbox_events` `unmatched` | kept 90 days after `received_at`, then the whole `payload` is replaced with `{"text": "[redacted]"}` and `redacted_at` set; kind, ids, times and `sender_id` stay; row stays (ADR-0008 row 5) |
| collected values in `runs.context` | replaced with `"[redacted]"` 90 days after `runs.ended_at`; `context_redacted_at` marks the row so later passes skip it; active runs are never redacted; run row stays (ADR-0008 row 3) |
| runs, waits, step_executions, automations | not purged |

**Metrics and alerts** (ADR-0008 row 9)

- Metrics use `prom-client`, with the registry in `src/shared/metrics.ts`. Export is pull: each api
  and worker replica serves `GET /metrics` in Prometheus text format (see Architecture), and a
  Prometheus-compatible scraper collects every replica.
- Alert rules are a Prometheus rules file committed in the repo; Alertmanager delivers them to one
  receiver chosen at deploy (U26, verified: the host provides both).
- Event counters are incremented after the transaction commits, so a rolled-back transition is never
  counted. Database-derived gauges come from ADR-0001's fixed-interval sampler, run in every worker
  every 30 s, and alert rules take `max` across replicas. A gauge that reports an age exports the
  absolute time as a Unix timestamp, and the rule computes the age with `time() - ...`, so a stalled
  sampler makes the age grow instead of freezing it. Each sampler pass sets
  `sampler_last_run_timestamp_seconds`, and the scrape config labels every target with its `role`
  (ADR-0008 row 9).
- Queue ages (`jobs_oldest_queued_seconds`, `jobs_oldest_running_seconds`) stay ages, 0 when no row
  qualifies, because a timestamp has no value for an empty queue; the sampler-alive alert covers
  them if the sampler stops (ADR-0008 row 9). `jobs/queueHealth` returns the queue gauges, the
  sampler in `worker/maintenance/` exports them, and the claim loop records `jobs_claim_seconds`
  (ADR-0001 Observability, ADR-0008 rows 9, 17).
- Every alerted counter with finite labels is created at 0 for each label combination at startup,
  from the `as const` lists in `src/db/enums.ts` and `jobs/kinds.ts`, so `increase()` sees the first
  increment after a restart (ADR-0008 row 9).
- Every database-derived alert depends on a live sampler, so the sampler-alive pair guards them all:
  staleness of `sampler_last_run_timestamp_seconds` above 120 s for 2 min, and
  `absent(up{role="worker"} == 1)` for 2 min (ADR-0008 row 9 and metric map). Delivery rests on the
  host's scraper and Alertmanager (U26, verified).
- Only two gauges carry an `account_id` label: the drain-time gauge, only for accounts with a
  backlog, and `subscription_last_ok_timestamp_seconds`, which is 0 when no success is retained
  (ADR-0008 rows 9, 20). The latter has one series per active account from each of up to 8 worker
  replicas, so the backlog-only bound does not hold for it; the active-account count, at most 10,000 (U36), is the
  scale variable for its series (up to 80,000 across 8 replicas), for the sampler's `subscriptionHealth` read (U18) and for the ticker's
  insert (U34, U36). `inbox_decode_errors_total` has no labels, so it is exported as 0 from start
  (ADR-0008 row 16).
- Metric names and alert thresholds per signal are in ADR-0008's metric map; the table below lists
  each signal and the ADR that requires it.

| Signal | Source |
|---|---|
| webhook-rate drop, ack p99 above 2 s, non-2xx ack rate above 1%, any 413 | ADR-0004 |
| account enters `paused_abuse` or `reauth_required` | ADR-0005 |
| a job goes `dead` (error log with `kind`, `dedupe_key`, `run_id`); `unknown_payload_v` dead after 24 h; the any-increase alert excludes `subscription_check` | ADR-0001, ADR-0008 metric map |
| `subscription_check` not succeeding for an active account: `time() - max by (account_id) (subscription_last_ok_timestamp_seconds) > 3600` for 45 min, `unless on() (app_sends_paused == 1)` | ADR-0008 rows 10, 12, 20 and metric map |
| sampler alive: `time() - max(sampler_last_run_timestamp_seconds)` above 120 s for 2 min; `absent(up{role="worker"} == 1)` for 2 min; every other database-derived alert depends on these two | ADR-0008 row 9 and metric map |
| an undecodable webhook item: any increase of `inbox_decode_errors_total` | ADR-0008 row 16 and metric map |
| `\u0000` stripped at ingest: `inbox_nul_stripped_total`, no alert (dashboard only) | ADR-0008 row 16 and metric map |
| strict re-parse failure rescheduling a job | ADR-0003 |
| `prompt_send_lag`: `prompt_sent_at IS NULL` and `opened_at` older than 1 h | ADR-0002 |
| `wait_unbound` (rebind conflict, `already_done` prompt) | ADR-0002 |
| a send recorded `unknown` and treated as delivered, including by a dead job's `onDead` | ADR-0005, ADR-0001 |
| a send for an account with no `accounts` row | ADR-0005 |
| oldest claimable queued age per priority, paused backlog count, oldest `running` age, claim duration; revisit when priority-2 age stays above 60 s for 5 min or p95 claim above 100 ms | ADR-0001 |
| database health as a metric and alert, not readiness | ADR-0004, ADR-0007 row 10 |
| per-account private-reply queue drain time (metric only, no alert named) | ADR-0005 |

Logs are Pino JSON with `run_id`, `job_id`, `job_kind`, `account_id`, `automation_id` from an
AsyncLocalStorage context; `info` for state transitions, `warn` for recovered anomalies, `error`
where a run or job ends on an error or an invariant needs a human (ADR-0006, ADR-0007 rows 6-7).

**Management routes** (ADR-0008 row 13)

All routes sit under `/v1` inside ADR-0007 row 14's auth plugin and are scoped by the token's account;
a resource of another account answers 404. ADR-0008 row 13 lists each route and its body; in outline:

| Group | Routes |
|---|---|
| Automations | create (publishes v1, upserts `accounts`, returns ADR-0003's overlap warnings), list, get, rename or reprioritise, publish a new version, list and get versions, disable (`stop_new_runs` or `cancel_in_flight`, which returns its `request_id`), enable; no delete, because runs pin versions and disable is the off switch |
| Runs | list (filter by automation and status) and detail |
| Routing outcomes | `GET /inbox-events?outcome` (why a comment started no run; `unmatched` DMs, ADR-0003) |
| Account | `GET /account` (`send_state`, pause fields), `POST /account/resume` and `POST /account/offboard` (ADR-0005) |
| Dead jobs | `GET /dead-jobs` (`listDead`, which excludes `subscription_check`) and `POST /dead-jobs/:id/retry` (`retryDead`; send kinds answer 409) |

The runs view is a query over `runs`, `waits` and `step_executions`, not a table; its list-item and
detail shapes are ADR-0008 row 13's. Pages are keyset descending, default 50, maximum 200, with an
opaque `nextCursor`: the runs list on `(created_at, id)` (ADR-0008 rows 7, 13), and `GET
/inbox-events` on `(received_at, id)` within an account, not `(created_at, id)`, served by
`(account_id, routing_outcome, received_at DESC, id DESC)` when filtered by outcome and by
`(account_id, received_at DESC, id DESC)` when unfiltered (ADR-0008 rows 13, 18). Errors use one envelope `{error: {code, message,
details?}}` from `setErrorHandler` (ADR-0008 row 13, ADR-0006).

**Operator actions**: list and retry dead jobs through the routes above (`retryDead` refuses send
kinds, whose recovery is a new run) (ADR-0001, ADR-0008 row 13); resume a paused or offboarded account, and offboard one that left (ADR-0005);
disable with or without cancelling in-flight runs (ADR-0003).

Dead jobs with no account (ADR-0001, ADR-0008): ADR-0007 row 14 scopes every management query by
the token's account, so a dead `retention_sweep`, which belongs to no account, is not reachable
through the management routes. It is visible through its `jobs_dead_total` alert and error log, and
an operator retries it with a script that calls `jobs/retryDead`; that is the permanent path.

## Reversibility

This section only collects what the ADRs say about undoing their decisions. Editing this document
costs nothing; the shapes it describes do not all share that property.

**Permanent** (no option undoes them)

- Redaction of collected values in `runs.context` and of `unmatched` payloads at 90 days (ADR-0007
  row 5, ADR-0008 row 5); an `unmatched` row older than 90 days can no longer be replayed (ADR-0008
  Consequences).
- The 30-day `inbox_events` delete: a replay after day 30 is impossible and Meta keeps no event
  history (ADR-0001).
- The 2xx ack of an undecodable webhook item gives up Meta's redelivery of it: its only copy is the
  stored raw `payload`, deleted 30 days after `received_at`, and the operator re-decode script
  recovers it only inside that retention and the platform windows (7 days for a private reply, 24 h
  for a comment reply) (ADR-0008 row 16, ADR-0001).
- Delivered DMs, public comment replies and Meta enforcement actions (ADR-0005, ADR-0002).
- Every terminal run keeps its `once_key` (ADR-0003): runs ended by `policy_migration` (ADR-0002),
  cancelled runs, and runs ended by `onDead`, including those ended after a worker rollback past
  24 h (ADR-0003, ADR-0001).
- A published version cannot be corrected for runs already started; the only remedy is
  cancellation, which keeps each run's `once_key`, so affected users cannot re-trigger that
  automation on that post (ADR-0003 Consequences).
- Dead `subscription_check` rows, deleted 7 days after `finished_at`; accepted because the next
  bucket checks again (ADR-0001, ADR-0008 rows 13, 21).
- The upcaster obligation: every published `schemaVersion` keeps its upcaster as long as a run or
  `current_version_id` points at it (ADR-0003); runs and versions are never purged and automations
  have no delete route (ADR-0001 retention, ADR-0008 row 13), so in practice that is forever.

**Frozen at first production write** (a data migration over live rows after it)

- ADR-0008 rows 1-7 and 14: renaming a run status or end reason, relaxing or tightening the NOT
  NULL trigger columns, changing a key or unique constraint, or changing the hashed `external_id`
  format (ADR-0008 Consequences).
- ADR-0007 rows 1-4: uuid keys, `text` + `CHECK` enumerations, `timestamptz`, `jsonb` (ADR-0007
  Consequences). Exception: a `CHECK` list can still be extended in a plain migration (ADR-0007 row
  2, ADR-0008).
- ADR-0003's v1 definition field semantics and micro-formats, such as the `trigger_key` and
  `once_key` shapes, because versions are persisted and pinned and the format is part of the API;
  changes toward more generality stay cheap through an upcaster (ADR-0003).
- ADR-0001's persisted payload and dedupe-key formats and its handler contract; changing them also
  means draining future-dated jobs (ADR-0001).
- ADR-0006's normalized Meta times: a unit error can be backfilled only within the 30-day
  `inbox_events` window (ADR-0006).

**Two-way** (a code, config or migration change)

- Topology: roles are entry points over the same modules; the costly part is the one-Postgres
  transactional model (ADR-0004).
- Toolchain: every axis, from config-sized to days of work once the backend exists (ADR-0006 cost
  table).
- Send-policy tables, error classes, constants, guards and buckets (ADR-0005).
- Clash policy and correlation key, by migration with no data loss (ADR-0002).
- The queue implementation, at migration cost (ADR-0001).
- Indexes, metric names, retry values, the ticker and the routes (ADR-0008); the `/v1` route shapes
  stay two-way until a client uses them (ADR-0008 Consequences).
- Product defaults such as step defaults and the email validator (ADR-0007 rows 11, 13).

**First-production-write gate.** ADR-0008 fixes its frozen rows while the tables are empty, and
ADR-0006 requires the time-field fixture before the first production write. In this document's
Unverified premises table, the checks that must pass before that write are:

- before scaffold: none left (U24, U25, U29 and U33 passed on 2026-11-29);
- before first production write: U1-U10, U12, U13, U15-U20, U22, U23, U27, U28, U30, U31, U34
  and the budget part of U36 (U26 and U32 passed on 2026-11-29).

Of these, a failure of U2 or U5 (`once_key`), U6 (every `(platform, account_id, ...)` key), U16
(`trigger_key` dedupe), U17 (stored Meta times) or U28 (hashed `external_id`) would change a frozen
shape.

## Unverified premises

Each row is a premise the design relies on that nobody has checked yet. U1-U29 are marked
UNVERIFIED, Premise or Assumption (or "assumed") in their ADR. U30-U36 are stated as premises in no
ADR: for U30, ADR-0006 marks only "full-icu defaults in official Node binaries" UNVERIFIED and
ADR-0003 marks only `Intl.Segmenter`'s full-ICU need, saying "Lookarounds avoid that dependency", so
the ICU need of NFKC and `\p{…}` is this document's premise. For
U31-U36, ADR-0006 calls its 5 s margin a judgment call, ADR-0004's budget is arithmetic on
`max_connections`, ADR-0004 makes this service the webhook receiver without checking for other consumers of the events, ADR-0008 row 16 sizes ingest by
entries rather than events and fixes no insert order, no ADR bounds the size of the ticker's
`enqueueMany` job list, and ADR-0008 row 12 sets the check rate without a budget or an account
ceiling. Sampler liveness is not a premise: ADR-0008 row 9 and its metric map alert on it. They are recorded here so each gets a check. This document labels every row UNVERIFIED until its check passes; U24, U25, U26, U29, U32 and U33 have passed and are marked VERIFIED, and U36 is partly verified. Items an ADR marks
UNVERIFIED but says it does not rely on (the node-postgres checkout default, Oxlint restricted-import
and restricted-syntax rules, a kysely-codegen enum override, facts about rejected options) are left
out.

This table is the checklist. ADR-0005's pre-production sandbox task names only U7, U8, U9, U10 and
U13. The other rows whose check is a sandbox step (U1-U6, U12, U15, U28, U31) are not on that list, even
where ADR-0002 or ADR-0003 refers to "ADR-0005's sandbox pass" for them. The Gate column gives the
latest point by which each check must pass:

- **before scaffold**: the answer changes what gets built;
- **before first production write**: the answer changes a shape that freezes at that write (see
  Reversibility), or the check needs a build, a sandbox or the deploy setup;
- **after launch**: a failure shows in a metric or log and costs no data migration. A premise whose
  failure is silent does not qualify, which is why U12 is gated before the first production write.

| # | Premise | If false | Check that settles it | Gate | ADR |
|---|---|---|---|---|---|
| U1 | UNVERIFIED: the comment `from.id` equals the messaging IGSID | waits on `from.id` are unreachable until rebind; the alias path becomes the normal path | sandbox: comment from a second test account, compare `from.id`, `recipient_id` and the reply DM's `sender.id`, under both login types | before first production write | ADR-0002 |
| U2 | UNVERIFIED: one user keeps the same `from.id` across comments | aliases stop deduplicating users; `once_key` weakens | sandbox: two comments from one account | before first production write | ADR-0002, ADR-0003 |
| U3 | UNVERIFIED: a DM sent after the next prompt's attempt started answers that prompt | a late follow-up can be credited to the new question | sandbox: redelivered webhook `timestamp` equals the original; an in-window DM after a private reply to a different comment does not break an open wait | before first production write | ADR-0002 |
| U4 | UNVERIFIED: Meta allows a second private reply to a user who has not answered (to a different comment) | promoted first prompts fail; Reject becomes the better clash policy | sandbox pass | before first production write | ADR-0002 |
| U5 | UNVERIFIED: the private-reply cap is one per comment, not per user per media | `once_key` must drop `automation_id`; ADR-0003 calls this a pre-launch gate | sandbox pass | before first production write | ADR-0003, ADR-0005 |
| U6 | UNVERIFIED: `account_id` is `entry.id` for comments and DMs | routing by account breaks | sandbox pass plus a fixture test | before first production write | ADR-0002 |
| U7 | UNVERIFIED: a second private reply returns code 10900 "already replied" (551, 100/2534025 as candidates) | `already_done` misclassified as permanent | sandbox pass | before first production write | ADR-0005 |
| U8 | UNVERIFIED: echoes are delivered for API sends, with matching text and known latency | every `send_message` ambiguity ends in a resend (fallback: option D) | sandbox: compare sent and echoed text, measure latency | before first production write | ADR-0005 |
| U9 | UNVERIFIED: our own comment reply is readable right after a timed-out POST (fields, `parent_id ?? comment_id` target, 5 s window, ordering, pagination, lag) | a landed public reply is missed and recorded `unknown` | sandbox pass | before first production write | ADR-0005 |
| U10 | UNVERIFIED: meanings of codes 4, 17, 341, 368 and which 613 subcodes occur | wrong pause scope or a needless `paused_abuse` | sandbox pass; 368 cannot be provoked, revisit from the surfaced-code log | before first production write | ADR-0005 |
| U11 | UNVERIFIED: code 2 can hide a landed send | one extra DB read and +60 s per such error | no check planned; cost bounded | after launch | ADR-0005 |
| U12 | UNVERIFIED: a 5xx with a Meta error body means nothing landed | a landed send is retried as `retryable`: a duplicate DM or prompt, with no metric or log that tells it from a normal retry (the per-step cap of two sends bounds it) | sandbox pass, surfaced-code log | before first production write | ADR-0005 |
| U13 | UNVERIFIED: bucket values fit Meta's per-endpoint limits; usage numbers track the buckets | throttling or under-use | sandbox burst probe of public replies, DMs and prompts at and above `send_tokens` capacity | before first production write | ADR-0005, ADR-0004 |
| U14 | UNVERIFIED (Premise in ADR-0005): private-reply demand stays under about 700/h per account | prompts queue for hours (latency), and leads are lost past ~117k queued prompts per account (7-day guard) | per-account drain-time metric | after launch | ADR-0005 |
| U15 | UNVERIFIED: `GET /subscribed_apps` reports Instagram Login subscriptions | `subscription_check` cannot see a lost subscription (fallback `/{app-id}/subscriptions`) | sandbox pass | before first production write | ADR-0004 |
| U16 | UNVERIFIED (assumed in ADR-0003): ad-post duplicate webhooks share comment id and post id | duplicate runs on ad posts | replay a captured ad-post payload through ingest | before first production write | ADR-0003 |
| U17 | UNVERIFIED: unit and presence of each Meta time field (`entry.time` as fallback) | guards misfire by a unit factor; backfill only within 30 days | fixture test from a real payload | before first production write | ADR-0006 |
| U18 | UNVERIFIED: load of tens of jobs/s; ingest p99 commit under 200 ms at 50 events/s with 8 workers; management traffic low-volume; `process_inbox` queue delay acceptable | ack latency or routing delay grows (fallbacks: per-kind lanes, third role) | Testcontainers load test with echoes, one hot account, a 1000-entry batch with multi-item entries (U34), management load, a sweep over seven days of `done` jobs through the `jobs`, `inbox_events` and `outbound_echoes` sweep indexes, the two row 18 indexes on `inbox_events` (full indexes written at ingest, echo rows included; the outcome index again on the router's `routing_outcome` update), and each worker's ticker (60 s) and sampler (30 s, including `subscriptionHealth`) sharing its pool of 5; all at U36's stated 10,000 active accounts, with seven days of `subscription_check` rows at that count (about 672 retained `done` rows per account) and one subscription gauge series per account per replica. `subscriptionHealth` must enumerate the active accounts to report 0 for one with no retained success, and row 7's index serves only the `jobs` side, so its cost depends on the query shape: Postgres has no loose index scan, so a `GROUP BY` over `jobs` reads every retained row, while a per-account lookup reads one index entry per account | before first production write | ADR-0001, ADR-0004, ADR-0008 rows 7, 9, 12, 18, 20 |
| U19 | UNVERIFIED: a 1000-entry batch fits the webhook route's body limit (Fastify's default is 1 MiB) | 413s count toward unsubscribe | measure the 1000-entry fixture, with multi-item entries (U34); set the limit at ~4x | before first production write | ADR-0004 |
| U20 | UNVERIFIED: Kysely `forUpdate().of('jobs')` exists | claim written with the `sql` template | compile plus a Testcontainers query | before first production write | ADR-0001, ADR-0006 |
| U21 | UNVERIFIED: `jobs/` is about 500-700 lines | more owned code than estimated | measure the merged module | after launch | ADR-0001 |
| U22 | UNVERIFIED: kysely-codegen output survives `erasableSyntaxOnly`; dependency `.d.ts` files pass tsc 7; tsgolint tracks `tsc`'s TS 7.x | type-check or lint breaks | `tsc --noEmit --skipLibCheck false` probe after install; pin TS to a matching tsgolint | before first production write | ADR-0006 |
| U23 | UNVERIFIED (Assumption in ADR-0006): NTP keeps hosts within 1 s | leases and windows misfire by the skew | host setup runs NTP | before first production write | ADR-0006 |
| U24 | VERIFIED 2026-11-29 (product owner, drmozg): the existing comment-reply and messaging integration also exposes the non-send calls the port needs (`listCommentReplies`, `getSubscribedApps`, `subscribe`) | storing tokens in this backend becomes a new ADR before the adapter is written | product owner | before scaffold (passed 2026-11-29) | ADR-0008 row 11 |
| U25 | VERIFIED 2026-11-29 (product owner, drmozg): the integration passes back what ADR-0005's error classes need (Meta `code` and `error_subcode`, before or after the write, the usage header) and does not retry POSTs itself | send ambiguity is misclassified with no error; the adapter needs direct Graph calls (a new ADR) | product owner, together with U24 | before scaffold (passed 2026-11-29) | ADR-0008 row 11 |
| U26 | VERIFIED 2026-11-29 (product owner, drmozg): the host provides a Prometheus-compatible scraper and an alert receiver for Alertmanager | the alerts other ADRs require have no delivery path | deploy setup | before first production write (passed 2026-11-29) | ADR-0008 row 9 |
| U27 | UNVERIFIED: the current `prom-client` version and its types pass tsc 7 | type-check breaks on the metrics registry | `npm view prom-client version`, then ADR-0006's `--skipLibCheck false` probe | before first production write | ADR-0008 row 9 |
| U28 | UNVERIFIED: a redelivered edit or reaction is byte-identical, so its hashed `external_id` dedupes | a duplicate edit row (harmless, edits are ignored) | a captured sandbox payload | before first production write | ADR-0008 row 5 |
| U29 | VERIFIED 2026-11-29 (product owner, drmozg); Premise in ADR-0007: a gateway exists that issues short-lived, account-scoped HMAC tokens and is the sole holder of the shared secret | any other holder of the secret can forge tokens for any account (silent cross-tenant access); with no gateway the management API has no client | product owner and deploy setup, together with U24 | before scaffold (passed 2026-11-29) | ADR-0007 row 14 |
| U30 | UNVERIFIED: the production Node build has ICU, so NFKC `normalize` and `\p{…}` work in the keyword matcher | keyword matching breaks on a `--with-intl=none` build | start check or CI test on the production image | before first production write | none states it; touches ADR-0006 (full-icu defaults), ADR-0003 (matcher) |
| U31 | UNVERIFIED: Meta's clock stays within the 5 s margin of our Clock (U23 covers only our own hosts) | fast correct answers are stored `unmatched`; window guards misfire by the skew | sandbox: compare a reply's Meta `timestamp` with the Clock times of the same exchange | before first production write | ADR-0006 |
| U32 | VERIFIED 2026-11-29 (product owner, drmozg): Postgres keeps `max_connections` 100 with 3 reserved, and no other client uses the 2-connection margin | a surge deploy at full replica count is refused connections; ingest answers 5xx during deploys | deploy setup: compare `SHOW max_connections` with ADR-0004's budget | before first production write (passed 2026-11-29) | ADR-0004 |
| U33 | VERIFIED 2026-11-29 (product owner, drmozg): nothing else in the product consumes the app's comment and messaging webhooks, so moving the registration to this service (ADR-0004) breaks no other feature | retiring the existing receiver silences whatever else read those events; keeping both registered is not possible for one app callback, so the other consumer needs a feed from this service (a new ADR) | product owner, together with U24/U25 | before scaffold (passed 2026-11-29) | ADR-0004 (webhook route) |
| U34 | UNVERIFIED: one webhook request's events fit one ingest statement. Events per request are at most entries times items per entry, and G6 caps only entries; the multi-row CTE stays under the 2 s `statement_timeout` and under Postgres's 65,535 bind-parameter cap, which per-column binding can reach in the low thousands of events and one array or `jsonb` parameter for all rows avoids. The same ceiling applies to the ticker's `jobs/enqueueMany` job list, one row of about 10 columns per active account, which per-column binding reaches at a few thousand accounts (at U36's stated 10,000 accounts that is
about 100,000 parameters, so only binding the job list as one array or `jsonb` parameter passes this check) | the oversized request fails the same way on every redelivery and its events are lost after Meta's 36 h; loud (non-2xx alert) but costs data. An oversized ticker insert fails on every tick, so no active account gets a check, and every account's subscription-age alert fires about 1 h 45 min later: an app-wide page caused by the account count, not by Meta | U18/U19 fixtures with multi-item entries, sized past the cap under per-column binding, and an `enqueueMany` call at the U36 account count; record which binding form `jobs/ingest` and `jobs/enqueueMany` use | before first production write | none states it; touches ADR-0008 rows 12, 16, ADR-0001 (`ingest`, `enqueueMany`), ADR-0004 (ack bound) |
| U35 | UNVERIFIED: concurrent ingest statements do not insert overlapping `(platform, external_id)` keys in opposite order, or the deadlocks they cause stay rare | a 40P01 after `deadlock_timeout` aborts one request, which answers 5xx and Meta redelivers; bounded and self-healing, visible as non-2xx and a deadlock log | an overlapping-batch case in the Queue suite's `ingest` atomicity test; watch 40P01 in logs | after launch | none states it; touches ADR-0008 row 16, ADR-0001 (`ingest`) |
| U36 | PARTLY VERIFIED 2026-11-29: the product owner (drmozg) sets the ceiling at N = 10,000 accounts with `send_state = 'active'` (G5 bounds no account count; an account that leaves is `offboarded` and drops out of N, ADR-0005, ADR-0008 row 20), about 40,000 checks per hour. Still UNVERIFIED: 4 `subscription_check` Graph reads per active account per hour (96 a day) through the existing integration fit Meta's app-level budget and the integration's own limits at that N. N also sets U18's sampler and scrape load and U34's ticker insert size | the checks use budget sends need, and a code 4 then pauses every account through `'*'` (the checks pause with it, ADR-0008 row 20); when the pause lifts, the skipped checks of every bucket in it become claimable together (up to N x pause length / 15 min) and can draw the same budget again: a self-inflicted re-pause. Visible through the pause metrics | product owner, together with U24 ("the integration tolerates N accounts x 4 reads/h", with N stated), plus U13's burst probe | before first production write | none states it; touches ADR-0008 rows 12, 20, ADR-0004 |

## Testing strategy

All suites run on Vitest with Testcontainers Postgres and an injected Clock; no fake timers (ADR-0006).
Each ADR's Confirmation section is the test list; this table only points at them.

| Suite | Covers | ADR |
|---|---|---|
| Queue | claim exclusivity, reclaim, fencing, heartbeat abort, enqueue conflicts, `ingest` atomicity, unknown versions, `onDead` (a job with no attempt still ends its run; a dead `send_message` or prompt job whose latest attempt is `unknown` is treated as delivered), pause filter, `cancel_runs` over 250 runs, retention batches, `retryDead` refusing send kinds and clearing `finished_at` on others, `listDead` omitting `subscription_check` | ADR-0001 |
| Correlation and concurrency | early reply, reply vs timeout, queueing and promotion, rebind and re-route, alias conflicts, guards at promotion, `prompt_send_lag`, duplicate DM | ADR-0002 |
| Definitions and routing | publish passes, v1 fixture and snapshot, strict re-parse, winner selection, `once_key`, disable races, a comment matching only a disabled automation recorded `no_match`, keyword cases | ADR-0003 |
| Topology | webhook 200 with a blocked adapter, load test, `/readyz` under load, import-direction script, two-item fixture, CI two-process reference flow, SIGTERM | ADR-0004 |
| Send contract | fake platform for every outcome and error class, crash and stall per send, buckets across workers, pauses, resume and offboarding, guards, purpose branching; plus the sandbox pass | ADR-0005 |
| Toolchain | `pnpm check:fast` and `pnpm check`, Clock script bypasses, containment, pool sizes and SQLSTATE 57014, `db:types:check`, start checks, raw-body route | ADR-0006 |
| Conventions | redaction paths, retention redaction, management auth (no token, cross-account) | ADR-0007 |
| Data model and operations | run status, reason and `ended_at` pairing; redaction from `ended_at`; upserts that keep pause state and `last_inbound_at`; hashed `external_id`; concurrent version numbers; partial-index `EXPLAIN`s; `clock/` import rule; `/metrics` names and post-commit counters; non-send backoff; one job per key from two tickers; cross-account 404, `retryDead` 409, stable keyset pages; reconcile by `send_key`; a dead `reply_comment` job leaves the run `active`; `listDead` excludes `subscription_check` and its dead rows are purged at 7 days; `onDead` classifies a `reply_comment` step on a definition that fails the strict parser, and a null step type fails the run with an `error` log; a 1000-entry request is one statement and acks within the bound, while an undecodable item is stored as `other` and the rest of the request ingests; checks failing for 105 min raise the subscription-age alert, a `'*'` pause skips the check and suppresses the alert, an account with no retained success reports 0 and alerts, and a `reauth_required` account has no series; a stopped sampler raises the staleness alert within about 4 min, with no worker scraped the absence alert fires, and the first `paused_abuse` after a restart raises its alert; `listDead` omits an account's `subscription_check` jobs while its gauge reads their `finished_at`; a fallback row with no readable time or entry id, or with `\u0000`, still inserts, a decodable item with `\u0000` is stored stripped and the request acks 2xx, and the re-decode script adds a new row and keeps the original | ADR-0008 |

## Alternatives considered

Each ADR records its options and why they lost; they are not repeated here.

| Question | Alternatives weighed | ADR |
|---|---|---|
| What runs and persists automation execution | own tables and queue (chosen), DBOS, Temporal, pg-boss, Graphile Worker; Restate, Inngest, Trigger.dev, Hatchet, BullMQ, Absurd and a timer sweeper not shortlisted | ADR-0001 |
| How a DM finds its run, and what happens on a clash | keys K1, K2 (chosen), K3; supersede, queue (chosen), reject, fan-out, content routing; whole-run queueing, priority supersede, deterministic pick, surrogate contact key | ADR-0002 |
| How general automations are | fixed templates, linear typed steps (chosen), state machine, graph builder, ECA rules; code-as-definition excluded; versioning, matching (fall-through, `Intl.Segmenter` vs lookarounds), dedupe-scope and disable-mode sub-options | ADR-0003 |
| How the code is deployed | single process, two roles (chosen), three roles, microservices, serverless, two roles plus a webhook buffer; a transaction-mode pooler; per-kind worker lanes as the fallback | ADR-0004 |
| How sends survive ambiguity | plain retry, at-least-once, at-most-once, reconcile everywhere, per-step-type policy (chosen), text marker; per-send and pause and pacing sub-options | ADR-0005 |
| Which tools | per axis, runners-up: tsx/esbuild, `dist/`, Bun or Deno; typescript-eslint on the TS 6 alias, Biome, plain `tsc`; Drizzle, Prisma, raw `pg`, pgtyped or sqlc; TS migration modules, dbmate; Express 5, Hono, `node:http`; TypeBox, Valibot; Postgres `now()`, a hybrid DB-time Clock; `node:test`, pg-mem/PGlite/mocks, docker-compose Postgres; a hand-rolled JSON logger; npm, Bun | ADR-0006 |
| Small conventions | one main alternative per row: `bigserial` keys, Postgres `ENUM`, local time or one merged time column, normalized step tables, keep forever or delete the run, message text at debug level, debug tracing, skipping signature checks, reading `process.env` where used, `SELECT 1` readiness, required step fields, Handlebars, MX lookup, own auth or a plain account header | ADR-0007 |
| Schema and operational edges | per row: a `waiting` run status or one status per end reason, ids parsed from keys or read from the payload, run end time from the last attempt or version change, natural keys, payload path redaction, unique names or uuid-only versions, index-later, Clock folded into `shared/`, OpenTelemetry metrics, one retry budget, an `account_credentials` table, leader election or external cron, a runs projection table, attempts told apart by channel and time, the step type in the job envelope, one ingest CTE per event, maintenance handlers in `jobs/`, the redaction index for `GET /inbox-events`, a required `priority`, a per-account count of dead `subscription_check` jobs, purging jobs by `created_at` or `run_at`, `worker/maintenance/` querying `jobs` through `db/` | ADR-0008 |

## Cross-cutting concerns

- **Security**: webhook HMAC on the raw body with `timingSafeEqual` (ADR-0007 row 8); management
  routes behind the gateway with an HMAC-signed, short-lived, account-scoped token and current plus
  previous secret for rotation (ADR-0007 row 14), on the premise that the gateway is the secret's
  only holder (U29, verified); the api never calls Meta (ADR-0004); config is
  Zod-parsed at startup (ADR-0007 row 9). No Graph API page token is persisted: the adapter uses a
  service credential from config, and a token handed back per call lives in memory for that call
  only and is redacted from logs (ADR-0008 row 11). `/metrics` is outside the management auth plugin
  and not exposed by the ingress (ADR-0008 row 9).
- **Privacy**: collected values and unmatched DM text redacted after 90 days (ADR-0007 row 5), the
  whole raw payload of an `unmatched` row included (ADR-0008 row 5);
  message text, collected values, tokens, secrets and signature headers never logged (ADR-0007 row 6,
  ADR-0006); attempt rows and echoes store text hashes (ADR-0005).
- **Observability**: see Operations; `step_executions` and the runs view, a query rather than a
  projection table, replace a workflow history UI (ADR-0001, ADR-0008 row 13); the runs view shows `routing_outcome`, queued waits, `unmatched` DMs, end reasons
  and `unknown` / `expired` / `window_closed` attempts (ADR-0002, ADR-0003, ADR-0005).
- **Performance and capacity**: polling cost and latency of 200-500 ms per worker are accepted, with
  `LISTEN/NOTIFY` as the named fix (ADR-0001); connection budget and ingest bounds (ADR-0004).
- **Extensibility**: a new step type is a schema entry, an executor entry and, when it sends, a
  send-policy row, error mapping and window guard, with no migration (ADR-0003, ADR-0004,
  ADR-0005). A new comment-shaped trigger supplies its key functions, with no migration (ADR-0003).
  A non-comment trigger also needs one expand migration that relaxes the NOT NULL trigger columns
  on `runs` (ADR-0008 row 2). A second platform supplies a key prefix, one adapter and one inbound
  decoder, plus one expand migration that drops `CHECK (platform = 'instagram')` on `accounts` and
  a change that widens the claim join in `jobs/` (ADR-0008 row 4), as ADR-0003 and ADR-0004 also state. Branching arrives as `schemaVersion: 2` with an upcaster that is
  kept as long as any run or version points at schema version 1, which under current retention is
  forever (ADR-0003; see Reversibility). Every later `schemaVersion` keeps `steps[].type` at the
  same path, because `onDead` reads it raw (ADR-0008 row 15).
- **Rollout and compatibility**: ordinary releases use expand-then-contract migrations, `payload_v`
  write-old read-both and worker-before-api deploys. The reservation/activation and cancellation-fence
  migration is an exception: stop and coordinate workers and producers as described in Deployment
  and operations (ADR-0001, ADR-0003, ADR-0004, ADR-0008 row 7).
- **Toolchain prerequisites**: Node must be upgraded to 24.22.3 or later before scaffolding (G18,
  ADR-0006); enforcement depends on `git init`, pre-commit 4.4+ and CI existing (ADR-0006). Metrics
  add one runtime dependency, `prom-client`, and two operational components, a Prometheus-compatible
  scraper and Alertmanager or the host's equivalents (ADR-0008 row 9). CLAUDE.md is a dependent:
  ADR-0001's Affected components have its Stack line say that runs, waits and `jobs` (outbox and
  timers) are our tables and that the pg-boss or Graphile Worker fallback is not a drop-in, and
  ADR-0004 and ADR-0006 add a Commands section once scaffolding exists. The ingress allow-list is a deploy dependent (see Operations).

## Open questions

None remain: the three earlier questions were decided by the seventh amendment. Premise-guarded implementation choices are left to /build and are not open questions: the
binding form of `jobs/ingest` and `jobs/enqueueMany` (U34), the insert order of the ingest
statement (U35) and the query shape of `subscriptionHealth` (U18).

Decided by the second amendment (see Links), so not open: the `pnpm db:migrate` entry point
(`src/app/migrate.ts`, ADR-0006), dead `subscription_check` purge and `listDead` exclusion
(ADR-0001 retention, ADR-0008 row 13), the step-type source for `onDead` (ADR-0008 row 15), one
ingest statement per request (ADR-0008 row 16, ADR-0001, ADR-0004), the module for the sweep
handler and the sampler (ADR-0008 row 17), the `inbox_events` per-account index (ADR-0008 row 18)
and the `automations.priority` default (ADR-0008 row 19).

Decided by the third amendment (see Links), so not open: how a failing `subscription_check` is
alerted (the age gauge, ADR-0008 row 20 and metric map, replacing the dead-count rule) and whether
it runs during a `'*'` pause (it is skipped, ADR-0001 claim, ADR-0008 row 20); the column the 7-day
job purges count from and their indexes (ADR-0008 rows 7, 21); the `jobs/` operations
`worker/maintenance/` calls (ADR-0001 port, ADR-0008 row 22); `onDead` on a null or unknown step
type and the frozen `steps[].type` path (ADR-0008 row 15); and the per-item decode policy for
ingest (ADR-0008 rows 5, 16).

Decided by the fourth amendment (see Links), so not open: how a stalled sampler or an absent worker
fleet is alerted (the sampler-alive pair, and ages computed in the rule from exported timestamps,
ADR-0008 row 9 and metric map); which accounts are checked and reported (`send_state = 'active'`
only, ADR-0008 rows 12, 20, ADR-0001 `subscriptionHealth`); the decode-fallback row's values when
entry-level fields are unreadable or contain `\u0000`, and the replay path after a 2xx ack (ADR-0008
rows 5, 16); and the ticker's enqueue through `jobs/enqueueMany` (ADR-0008 row 12, ADR-0001 port).

Decided by the fifth amendment (see Links), so not open: whether `subscription_check` jobs carry
`jobs.account_id` (they do, and `listDead` excludes the kind, ADR-0008 row 13, ADR-0001); how an
alerted counter's first increment after a restart is seen (counters created at 0 per label
combination at startup) and how empty queue ages read (0, covered by the sampler-alive alert)
(ADR-0008 row 9); how a dead send job settles its step (from its latest attempt by `send_key`:
`unknown` is treated as delivered, no attempt or a known failure ends the run `send_failed`, and
`reply_comment` always ends `unknown`, ADR-0001 `onDead`, ADR-0005, ADR-0008 row 1); where
`\u0000` is stripped (from every stored payload at ingest, counted in `inbox_nul_stripped_total`,
ADR-0008 row 16 and metric map); the port operation behind the pre-deploy reader check
(`liveJobsOfVersion`), `enqueue`'s consumers, `retention_sweep` on `reschedule`, `retryDead`
clearing `finished_at`, and who produces and exports the queue gauges and `jobs_claim_seconds`
(ADR-0001); the column job retention counts from (`finished_at`, ADR-0006); and the keyset and
indexes of `GET /inbox-events` pages (ADR-0008 rows 13, 18).

Decided by the sixth amendment (see Links), so not open: the outcome of a comment that only a
disabled automation would match (`no_match`, ADR-0003); the migrations a non-comment trigger or a
second platform needs (ADR-0003, ADR-0004 D5, ADR-0008 rows 2, 4); the redaction wording (ADR-0001,
ADR-0002, ADR-0008 row 5); ADR-0004's metrics item (ADR-0008 row 9); `enqueue`'s consumers
(ADR-0001); and why a per-account throttle keeps `subscription_check` running (ADR-0008 row 20).

Decided by the seventh amendment (see Links), so not open: who receives Meta's webhooks (this
service, ADR-0004; U33, the check that nothing else consumes them, passed on 2026-11-29); operator access to dead jobs with no account (an
operator script, permanently, ADR-0001, ADR-0008); and offboarding churned accounts (`offboarded`
state and `POST /account/offboard`, ADR-0005, ADR-0003, ADR-0008 rows 13, 20).

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation is present in this repository; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T18:35:58Z
- **Human sign-off**: drmozg@2026-11-28T18:35:20Z
- **ADRs**: docs/decisions/0001 to 0008, read with all seven earlier signed amendments and the approved 2026-12-01 amendment in force.
- **Amendment** (sixth: disabled-only comments record no_match, migration wording aligned with ADR-0008, redaction/metrics/enqueue/per-account-pause text alignments): signed drmozg@2026-11-28T18:45:41Z
- **Amendment** (seventh: this service is Meta's webhook receiver, account-less dead jobs by operator script permanently, offboarded send_state with POST /account/offboard): signed drmozg@2026-11-28T19:31:53Z
- **Premise verified** (U33: nothing else in the product consumes the comment and messaging webhooks; product owner answer): signed drmozg@2026-11-28T20:22:13Z
- **Premises verified** (U24, U25, U26, U29, U32 verified; U36 partly verified at N = 10,000 active accounts; product owner answers): signed drmozg@2026-11-28T21:09:24Z
- **Amendment** (reservation/activation, cancellation sequence fence and coordinated rollout): approved by the user on 2026-12-01; synchronization written by Codex (`gpt-6.1-terra`), 2026-12-01T20:04:45Z; trigger: user-approved governance proposal.

- **Echo-policy clarification**: the user separately selected skipping echoes with absent text; empty text remains eligible for storage (ADR-0005).
