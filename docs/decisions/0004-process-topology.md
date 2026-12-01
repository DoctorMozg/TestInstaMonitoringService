---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Process topology and module boundaries: one codebase and one Postgres, api and worker roles

<!-- mz-gov:agdr start -->
agdr_id: agdr-process-topology
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:06:55Z
<!-- mz-gov:agdr end -->

## Links

Part of: [Backend architecture](../design/0001-backend-architecture.md)
Depends on: ADR-0001 (execution substrate), ADR-0002 (waits), ADR-0003 (automation model), ADR-0005 (send reliability),
ADR-0006 (stack and toolchain), ADR-0007 (health endpoints, retention)

## Context and Problem Statement

The system receives Meta webhooks, serves a management API for customers' automations, and runs
automation steps that call the Graph API and wait on users. Meta expects a 200 within about 5 s and
retries failed deliveries for up to 36 h, but it alerts after about 15 minutes of failures,
auto-unsubscribes after about 1 h, and keeps no event history (automation-backend research §3; identity research §5).
Graph API calls are slow and rate-limited (Meta send research §3). Run, wait and job state live in
one Postgres (ADR-0001). How should the code be split into deployable processes and into modules?

## Decision Drivers

- D1: webhook acknowledgment latency stays bounded while step execution is slow or backlogged.
- D2: a run or wait state change and the job it creates commit atomically.
- D3: webhook intake and step execution can be given capacity independently during bursts.
- D4: number of deployable units and moving parts a reviewer has to understand.
- D5: adding a platform or step type touches one adapter plus one inbound decoder (in `ingest/`), or one registry module; a step type needs no schema change, while a platform also needs ADR-0008 row 4's expand migration on
  `accounts` and a wider claim join.

## Considered Options

1. Single process (the greenfield baseline): ingest, management API and workers in one Node process.
2. Two roles: `api` (ingest + management) and `worker` (router, engine, jobs runner, adapters), one
   codebase and image, one Postgres.
3. Three roles: `ingest`, `management` and `worker`.
4. Microservices: ingest, management, engine and sender services behind a message broker, each with
   its own data.
5. Serverless: webhook function writes to a managed queue; step functions consume it.
6. Two roles plus a managed durable webhook buffer in front of ingest.

| Option | D1 ack isolation | D2 atomic state + job | D3 independent capacity | D4 units |
|---|---|---|---|---|
| 1 Single process | shared pool and crash fate; in-process limits only | yes | no, replicas scale both | 1 |
| 2 Two roles | separate process and pool; Postgres shared | yes | workers scale alone | 2 |
| 3 Three roles | as 2, plus event-loop and crash isolation for management | yes | workers and management | 3 |
| 4 Microservices | yes | no, outbox per service | per service | 4+ and a broker |
| 5 Serverless | yes for intake | partial, waits need durable state elsewhere | intake | function + managed queue + Postgres + a timer/wait store; vendor-bound |
| 6 Buffer + two roles | as 2, and intake survives a Postgres outage | yes behind the buffer; the buffer hop is a second delivery path | workers scale alone | 2 and a vendor |

D5 is the same for every option: it is a module property, not a topology property.

## Decision Outcome

Chosen option: "Two roles", because it isolates webhook acknowledgment from slow sends in a separate
process and pool while every state change stays in one Postgres transaction, with the fewest moving
parts that do both (D4). Options 3 and 6 add management isolation and outage buffering, for which
there is no measured need or uptime target yet. Moving between options 1, 2 and 3 changes entry
points, not modules, so the choice is cheap to revisit. The combined dev entry point is also the
option-1 fallback.

### Roles

- `api` (`src/app/api.ts`) verifies `X-Hub-Signature-256` on the raw body, decodes the payload in
  `ingest/` and splits batched webhooks into `inbox_events` rows (one per event: each `changes[]` or
  `messaging[]` item). It enqueues one `process_inbox` job per row (dedupe key `inbox:<inbox_event_id>`)
  through `jobs/ingest(trx, inboxEvents)` (ADR-0001), the only write the webhook route makes. All inserts
  and enqueues of one request are one multi-row SQL statement (see Guards). It also serves automation CRUD, publish, the runs view and account resume. It never calls Meta.
- "api never calls Meta" holds only while management needs no Graph calls. Any Graph-calling
  maintenance (token refresh, resubscribe, post-ID validation) runs as a `worker` job.
- `worker` (`src/app/worker.ts`, N replicas) claims jobs with `FOR UPDATE SKIP LOCKED` and runs
  routing, step execution, timeouts, sends and maintenance, at most 4 jobs at once per worker.
  Timeouts are jobs (ADR-0001).
- For local development one process can start both entry points; CI does not (see Confirmation).
- `jobs` and `inbox_events` are the api-to-worker contract and the cross-version contract during
  deploys. Payload compatibility (`payload_v`), unknown-kind handling and expand-then-contract
  migrations run before new code are ADR-0001's rules; this ADR relies on them and adds none.
- Health (ADR-0007 serves the endpoints; this ADR fixes their semantics). api `/readyz` reports only
  "not draining" and makes no database call, so a pool burst cannot pull every replica out at once;
  database health is a metric and an alert. `/healthz` is liveness only. The worker has no Fastify;
  it serves `/healthz` from `node:http` on an internal port.
- Shutdown. api: on SIGTERM flip `/readyz` to 503, wait one probe period (5 s), then call
  `fastify.close()`, which refuses new requests and waits for in-flight ones. Worker: stop claiming,
  wait up to 25 s (adapter timeout plus commit margin, inside common 30 s termination graces), then
  exit; unfinished jobs are reclaimed when the lease expires (ADR-0001, ADR-0005's ambiguous-send path).

### Guards on the shared Postgres

Premise: worker polling and `jobs` churn share Postgres with ingest. Separate processes isolate the
runtime, not the database. The design holds while ingest p99 commit time stays under 200 ms at 50
events/s with 8 workers saturating `jobs`. Rate is counted in events per second (a webhook holds 1
to 1000 entries). Echo webhooks (`is_echo`) arrive once per bot DM we send (the reference flow sends
two per lead), so echo volume tracks our send rate, not the inbound DM rate; the load test emits the
echoes its sends produce. One hot account above its send bucket is part of the mix. These figures are starting points, UNVERIFIED until the load test calibrates
them. Guards:

- Connection budget: api 10 per replica, split into an ingest pool of 8 and a management pool of 2 so
  management queries cannot starve webhooks; worker pool 5 per replica. At most 4 api and 8 worker
  replicas: 4x8 + 4x2 + 8x5 = 80 connections steady state. A rolling deploy adds one replica per
  role: 4x10 + 8x5 + 10 + 5 = 95 of 97 usable (`max_connections` 100 minus 3 reserved). Migrations
  run as a separate pre-deploy step (`pnpm db:migrate`) before the surge. A transaction-mode pooler to
  widen the 2-connection margin is rejected (D4): it is one more unit to run for a margin that is not
  yet the constraint.
- Ingest is bounded end to end: pool checkout `connectionTimeoutMillis` 1 s (set explicitly; the
  node-postgres default is UNVERIFIED and not relied on), and the inbox insert plus the
  `process_inbox` enqueue run as one SQL statement (a CTE, `jobs/ingest`) inside an explicit transaction
  under `SET LOCAL statement_timeout = '2s'`. The ack is bounded by checkout (1 s) plus the CTE (2 s)
  plus round trips and the commit, which fits in about 3 s of Meta's 5 s. A fast failure is still a 5xx that Meta
  redelivers; the bound saves connections, it does not avoid redelivery. ADR-0006 applies
  `pg.Pool({ max })` per role from config (the pg default of 10 everywhere would exceed the budget).
- Worker send concurrency: at most 4 jobs per worker. Every send channel takes a token from a
  per-account bucket in Postgres (ADR-0005: private replies from `pr_tokens`, everything else from
  `send_tokens`), so replica count cannot burst one account. Bucket values (capacity 10, refill 2/s
  for `send_tokens`) are UNVERIFIED config, tuned in the pre-production sandbox. Extra replicas raise
  throughput across accounts, never within one account.
- Job priority, lowest number claimed first (`ORDER BY priority, run_at`, ADR-0001), from the kind map
  in `jobs/kinds.ts`: `process_inbox` 0; `wait_timeout` and `reroute_unmatched` 1; `execute_step`,
  `send_prompt` and `send_retry_prompt` 2; `cancel_runs`, `subscription_check` and `retention_sweep` 3.
  A backlog of rate-limited sends cannot starve routing or timeouts. All kinds share one claim loop; a
  worker busy in a send is occupied for at most the 10 s adapter timeout. Queue delay of
  `process_inbox` under saturation is measured in the load test (UNVERIFIED); if it fails, per-kind
  worker lanes are the fallback.
- Poll backoff on an empty queue (250 ms to 2 s, claim again immediately while work is found) is
  ADR-0001's; this ADR requires it.
- Alerts: webhook-rate drop (200s acked, counted in-process, not from `inbox_events`, so it still
  fires when Postgres is down), p99 ack latency above 2 s, non-2xx ack rate above 1%, and any 413.

### Webhook route

This service is Meta's registered webhook receiver for the app's comment and messaging fields; the
existing receiver is retired for those fields, and this backend owns the app subscription through
`subscription_check`. The brief's "receiving already exists" is read as Meta's delivery plus the
existing send and reply integration. Moving the registration is a deploy step.

Explicit `bodyLimit` on the webhook route (Fastify's default is 1 MiB). A 413 is redelivered and
counts toward Meta's unsubscribe threshold. The value is set after measuring a 1000-entry batch
fixture, at about 4x the fixture size; whether the default fits is UNVERIFIED. The buffer content-type parser is registered in a
plugin scope that holds only the webhook route (Fastify scopes `addContentTypeParser` to the plugin
that declares it), so management routes keep the normal JSON parser.

### Subscription health

`subscription_check` is a `worker` job (dedupe key per account and 15-minute bucket, ADR-0001) in
`worker/maintenance/`. It calls the platform port's `getSubscribedApps` and, when the subscription is
missing, `subscribe` (real and fake adapter). It restores future delivery only; events sent while
unsubscribed are not recovered. That `GET /subscribed_apps` reports Instagram Login subscriptions is
UNVERIFIED (the evidence is Messenger docs). It is checked in the pre-production sandbox; the
fallback is the app-level `/{app-id}/subscriptions` read.

### Module boundaries

```
app/ -> everything (composition roots)        platform/port   (no internal imports)
ingest/ -> jobs, db, shared                   platform/instagram, platform/fake -> platform/port
management/ -> automations, jobs, db, shared  db/, shared/ -> (nothing internal)
automations/ -> db, shared                    jobs/ -> db, shared
routing/ -> automations, engine, waits, jobs, db, shared
engine/ -> automations, platform/port, waits, jobs, db, shared
waits/ -> jobs, db, shared                    worker/maintenance/ -> platform/port, jobs, db, shared
```

- `platform/port` holds the `PlatformGateway` interface and the error-class types (ADR-0005's classes).
  Engine, `worker/maintenance/` and adapters import it; adapters import nothing else internal. It
  also carries `getSubscribedApps` and `subscribe`.
- `waits/` holds the single wait closer (ADR-0002); both `routing/` and `engine/` import it.
- Step registry split (ADR-0003 owns the registry; it adopts this split): `schema` and `sends`
  metadata live in `automations/`; `execute` lives in `engine/`. The worker registers executors at
  startup, and a test fails if a schema has no executor. This keeps engine and platform out of the
  api's import graph.
- `src/app/api.ts` must not reach `routing/`, `engine/` or `platform/*` transitively; `ingest/` must
  never import `routing/` or `engine/`.
- Enforcement: a small import-direction script in `pnpm check:fast` (commit hook; no Docker) holds the matrix as data, scans static
  imports, `export ... from` and `import()` string literals under `src/`, resolves `#` subpath
  aliases, and computes the api entry point's transitive closure. It also limits `kysely` and
  `#db/types` imports to `src/db/` and `src/jobs/`. No new dependency. knip finds only
  unused code. Oxlint per-directory restricted-import rules are not relied on (UNVERIFIED that they
  express this matrix).

### Consequences

- Good, because a Graph API slowdown or worker backlog only delays sends; webhooks keep getting 200s
  (D1), so Meta does not retry-storm or unsubscribe.
- Good, because state and the next job commit together; there is no broker to keep in sync (D2).
- Good, because workers scale separately from one image (D3), bounded by the connection budget.
  Replicas help backlogs spread over many accounts only; one account's backlog is paced by its buckets.
- Good, because the system is two process types plus Postgres (D4).
- Bad, because worker load shares Postgres with ingest. A burst raises poll load, connection use and
  `jobs` churn exactly when ingest peaks. Guards bound it; they do not remove it.
- Bad, because a Postgres outage stops intake and execution together. Meta may unsubscribe after about
  1 h of failures and keeps no history, so an outage longer than that loses events silently.
  `subscription_check` and the in-process webhook-rate and non-2xx alerts limit the damage to the outage window. Option 6
  would remove this exposure. A database failure local to one api replica is caught by the non-2xx
  alert, not by readiness.
- Decided later by ADR-0008 row 9: `prom-client`, pull `GET /metrics`, a Prometheus-compatible scraper and Alertmanager;
  the alert receiver stays UNVERIFIED there.
- Bad, because both roles read and write the same tables across versions. A rolling deploy runs mixed
  versions; ADR-0001's compatibility and migration rules are what keep that safe.
- Bad, because the single-process dev mode cannot catch in-process coupling (see Confirmation).
- Neutral, because management shares the `api` process with ingest. Its traffic is low-volume CRUD
  (UNVERIFIED, checked by ack latency during management load; the separate pool of 2 already shields ingest connections); if that fails, a third role needs
  a new entry point (`src/app/management.ts`), route registration split from the webhook route and
  an ingress rule, with no module changes.
- Neutral, reversibility: two-way door. Process roles are entry points over the same modules. The
  costly part is the one-Postgres transactional model (ADR-0001). A later service split follows the
  code seams only; modules that share a transaction (ingest and jobs, routing with runs, waits and
  jobs) need an outbox per service.

#### Affected components

- New: `src/app/api.ts`, `src/app/worker.ts`, `src/platform/port`, `src/waits/`,
  `src/worker/maintenance/`, the import-direction script.
- Changed by this decision: `pnpm check:fast` (new step), deploy config (two services, connection
  settings, 30 s termination grace (worker drain 25 s), readiness probe period 5 s with failure
  threshold 1, surge 1 replica per role, rollout `db:migrate`, then `worker`, then `api`,
  pre-deploy migration), alerting (webhook rate, ack p99, non-2xx
  rate, 413).
- Must adopt (each is fixed by this ADR's text; none is assumed already landed): ADR-0001 (the
  `ingest(trx, inboxEvents)` operation, claim priority map, poll backoff, 25 s drain, `subscription_check` kind), ADR-0002 (`waits/` closer),
  ADR-0003 (registry split), ADR-0005 (second send bucket, error types in `platform/port`),
  ADR-0006 (per-role `pg.Pool({ max })`, ingest timeouts and CTE, `bodyLimit`, plugin scope),
  ADR-0007 (`/readyz` without database call, `/healthz`, worker `node:http` port).
- Downstream: docs/design/0001-backend-architecture.md (module list and edges) and CLAUDE.md
  Commands (api, worker, combined dev).

### Confirmation

- Webhook route returns 200 with an adapter injected that blocks forever.
- Load test (Testcontainers): concurrent webhooks at the stated event rate, including the echo
  webhooks its sends produce, one hot account above its send bucket, a 1000-entry batch, management queries running and a
  `retention_sweep` batch in progress, while workers saturate `jobs`. Every ack is under 2 s with no
  413. Record ingest p99 and `process_inbox` queue delay to calibrate the premise thresholds.
- `/readyz` stays 200 while workers saturate `jobs` and the pool is busy.
- Import-direction script runs in `pnpm check:fast`, including the api transitive-closure rule and the
  `kysely` / `#db/types` containment rule; one seeded bypass per rule is a test of the script.
- A two-item webhook fixture (two `changes[]` or `messaging[]` items) yields two `inbox_events` rows and
  two `process_inbox` jobs.
- CI runs the reference flow with `api` and `worker` as two separate processes that talk only through
  Postgres. The combined dev mode cannot catch module-level caches, in-memory counters or event
  emitters between ingest and routing, so CI does not use it.
- SIGTERM tests: the api flips `/readyz` to 503 before `fastify.close()` completes in-flight requests;
  a worker mid-send exits within 25 s and leaves no orphaned `in_flight` row.

## Pros and Cons of the Options

### 1. Single process

- Good, because it is one deploy unit and the simplest to run; identical replicas are safe under
  `SKIP LOCKED`.
- Bad, because the real couplings are crash and OOM shared fate, one connection pool, and CPU
  (Zod, HMAC, matching). Awaited Graph I/O does not block the event loop. Bounded concurrency and
  a second pool inside the process reduce contention but not shared crash fate.
- Bad, because replicas scale intake and execution together (D3).

### 2. Two roles

- Good, because it gets a separate process and pool for intake (D1) and atomic state (D2).
- Bad, because Postgres and deploys remain shared blast radius, and worker load reaches ingest through
  Postgres.

### 3. Three roles

- Good, because management traffic cannot affect ingest beyond the split pool option 2 already has;
  it adds event-loop and crash isolation for management.
- Bad, because it adds a deployable for low-volume CRUD with no measured need. Not now; revisit if
  management traffic moves ack latency.

### 4. Microservices with a broker

- Good, because services deploy and fail independently.
- Bad, because run, wait and job rows would span services, turning each step into a distributed
  transaction or an outbox-per-service design (D2), plus a broker and several services (D4).

### 5. Serverless with a managed queue

- Good, because intake scales to zero and up automatically.
- Bad, because day-long waits still need durable state and timers elsewhere, and per-invocation
  connections complicate Postgres access.
- Bad, because it binds the design to one cloud's queue semantics.

### 6. Two roles plus a managed webhook buffer

- Good, because it acks through a Postgres outage, the top Bad consequence above.
- Bad, because it adds a vendor and a second delivery path with its own signature check and
  deduplication, for a take-home with no uptime target. Rejected for now. Revisit if an outage
  longer than 1 h occurs, an unsubscribe is observed, or a recovery target is set. Product choice
  and cost are UNVERIFIED and would be researched then.

## More Information

- Related ADRs: ADR-0001 (jobs table, SKIP LOCKED workers, timers, payload compatibility, drain),
  ADR-0002 (wait closer), ADR-0003 (registry shape), ADR-0005 (send buckets, error classes, ambiguous
  sends), ADR-0006 (Fastify raw-body route, pools), ADR-0007 (health endpoints).
- Design doc: docs/design/0001-backend-architecture.md (component diagram and module split).
- Research: the automation-backend research report §3 (5 s acknowledgment, auto-unsubscribe) and the
  identity research §5 (36 h retries, batching).
- Revisit if: management traffic needs separate scaling (option 3); an outage or recovery target
  justifies the buffer (option 6); `process_inbox` queue delay fails the load test (per-kind worker
  lanes); a team boundary justifies a service split, with an outbox per service; branching
  (`onTimeout`) lands and `waits/` needs to import `automations/` (v1 has `end` only), which changes
  the import matrix.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:06:55Z
- **Amendment** (D1 panel follow-ups: migrate.ts in app/, dead subscription_check handling, ADR-0008 rows 15-19 and ingest batching, as applicable): signed drmozg@2026-11-28T16:11:23Z
- **Amendment** (sixth: disabled-only comments record no_match, migration wording aligned with ADR-0008, redaction/metrics/enqueue/per-account-pause text alignments): signed drmozg@2026-11-28T18:45:41Z
- **Amendment** (seventh: this service is Meta's webhook receiver, account-less dead jobs by operator script permanently, offboarded send_state with POST /account/offboard): signed drmozg@2026-11-28T19:31:53Z
