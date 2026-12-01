# 0007. Minor decisions: identifiers, storage conventions, logging, defaults

<!-- mz-gov:agdr start -->
agdr_id: agdr-minor-decisions
timestamp: 2026-11-28T15:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:50:01Z
<!-- mz-gov:agdr end -->

## Links

- Part of: [Backend architecture](../design/0001-backend-architecture.md)
- Depends on: ADR-0001 (jobs, retention), ADR-0003 (step definitions), ADR-0004 (api and worker
  roles), ADR-0006 (Pino, Zod, Clock)

## Status

Proposed.

## Context

ADR-0001 to ADR-0006 settle the large choices and own their own numbers (lease and adapter timeouts,
queue depth, send pacing, job retention, skew margin, connection budgets). A set of smaller choices is
left over. Each is easy to get inconsistent across modules and cheap to decide once: how rows are
identified, how enumerated values and times are stored, what the logs contain, how long personal data
is kept, and which defaults a customer gets when a step omits a field. None needs a full option analysis,
but each should have a recorded reason so a reviewer can see it was chosen, not defaulted into.

## Decision

We will apply these conventions everywhere in the backend.

| # | Decision | Main alternative | Reason |
|---|---|---|---|
| 1 | Primary keys are `uuid`, generated in the app with `crypto.randomUUID()`. Platform ids (comment id, IGSID, `mid`) are stored as `text` exactly as received. | `bigserial` keys | Ids can be created before insert (dedupe keys and job payloads reference them inside one transaction); platform ids are opaque strings and must never be parsed as numbers. |
| 2 | Every enumerated column (statuses, channels, error classes, prompt kinds) is `text` with a `CHECK` constraint. No Postgres `ENUM`. | Postgres `ENUM` | Values can be added or removed in a plain migration; `ENUM` values cannot be dropped. |
| 3 | All times are `timestamptz` in UTC. Business time comes from the `Clock` (ADR-0006). Meta event times are converted to `timestamptz` on write (ADR-0006), kept in their own columns and never overwritten by ours. | Local time; one merged time column | Window guards compare Meta's clock with ours under a stated skew margin; mixing them in one column would hide which clock a value came from. |
| 4 | Definitions, run context and job payloads are `jsonb`, each validated by Zod on read at the module boundary. | Normalized tables per step type | Step types are added as registry entries (ADR-0003); a column per field would need a migration per step type. |
| 5 | Collected input values (for example the email) live in the run context. 90 days after a run ends, `retention_sweep` replaces them with `"[redacted]"` and keeps the run row for the runs view. Unmatched inbound DMs are leads too: they are exempt from ADR-0001's inbox sweep and are redacted the same way 90 days after receipt. | Keep forever; delete the run | The value is the commenter's personal data and only matters until it reaches the customer. 90 days gives a quarter for export and support disputes while bounding how long personal data sits here; the run's history stays explainable. Redaction cannot be undone, which is the point. |
| 6 | Logs are Pino JSON with `run_id`, `job_id`, `job_kind`, `account_id`, `automation_id` from the AsyncLocalStorage context (ADR-0006). Message text, collected values, access tokens, app secrets and signature headers are redacted by Pino's `redact` paths, never logged. | Log message text at debug level | Comment and DM text is user content; debug logs get shipped and kept like any other log. Ids are enough to find the row. |
| 7 | Log levels: `info` for state transitions (run started/ended, wait opened/closed, send recorded), `warn` for recovered anomalies (rebind with differing ids, unknown job version released, echo unmatched), `error` where an error is handled and a run or job ends because of it, or where an invariant breach needs a human (for example ADR-0002's rebind conflict, which falls back but must be looked at). | Debug-level tracing of every job | Keeps the default log volume proportional to business events and makes `warn` a useful alert signal. |
| 8 | Webhook signatures: HMAC-SHA256 of the raw body with the app secret, compared with `crypto.timingSafeEqual`. A bad or missing signature returns 401 and is logged without the body. | Skip verification behind a private network | Webhooks arrive from the public internet; the raw-body route (ADR-0006) exists for this check. |
| 9 | Configuration is read once at startup from environment variables and parsed by a Zod schema; any invalid value stops the process with the variable name in the error. | Read `process.env` where used | One place validates config; a bad deploy fails at boot, not on the first job that reads the value. |
| 10 | Health: `GET /healthz` (process alive) on both roles; the api's `GET /readyz` reports only "not draining" and makes no database call (ADR-0004 owns the drain sequence). The worker serves `/healthz` from a `node:http` server on an internal port; it has no Fastify (ADR-0006). Database health is a metric and alert. | `/readyz` runs `SELECT 1` | A database check in readiness pulls every api replica out together during a pool burst, turning a slowdown into 503s for Meta, which counts toward unsubscribing; ingest already fails fast on its own budget. |
| 11 | Step defaults when a definition omits them: `collect_input.timeout` 24 h, `maxRetries` 2, `onTimeout` and `onInvalidExhausted` `end`. Defaults are filled in at publish time and stored in the version, so changing a default later never changes a published automation (ADR-0003 pins versions). | Require every field | 24 h matches the DM window after the user's last message; two retries is one chance to fix a typo plus one more. |
| 12 | Templates are `{{name}}` substitution only, no logic. A name not defined by an earlier `saveAs` fails publish (ADR-0003). Values are inserted as plain text; DMs and comment replies are plain text, so there is no HTML or markdown escaping. A literal `{{` is written with ADR-0003's escape. | A template language (Handlebars) | Customers write short messages; logic in templates would be a second, untested flow language next to the step list. |
| 13 | The `email` validator trims, lowercases the domain, and checks syntax with Zod's email check. No MX or SMTP lookup. | MX lookup | A lookup adds network latency and a new failure mode to the reply path; a wrong but well-formed address is the customer's lead-quality problem, not a correctness one. |
| 14 | The management API accepts only requests carrying a gateway-issued token (HMAC-signed with a shared secret from config, short expiry) that names the account id; every query is scoped by that id. Missing or invalid token → 401. Only the webhook route is exposed publicly; management routes are served behind the internal gateway and registered in their own Fastify plugin with the auth hook. This backend has no user accounts of its own. | Own auth; trust a plain account-id header | The brief says the product and its auth already exist, so we verify its assertion instead of duplicating login. A plain header would let any caller who reaches the route act as any account. Premise: the gateway is the only issuer of the secret. Rotation: config accepts a current and a previous secret, so the gateway can switch keys without downtime. Tests: no token → 401; a token for account A cannot read or change account B's automations or runs. |

## Consequences

- Ids and enumerated values can be extended without data migrations, and every module agrees on the
  column types, so D1's data model can state them once.
- Personal data has a bounded life (90 days after a run ends) and never reaches logs; the cost is that
  support cannot read a lead's email from logs or from runs older than 90 days.
- Logs are smaller and safe to ship, at the cost of needing a database lookup to see what was sent.
- Readiness reports only draining and liveness only process health, so a database slowdown never pulls
  every replica out or causes restart loops; database health is alerted separately (ADR-0004).
- Rows 11 and 13 are product defaults; changing them is a code change with no migration. Rows 1–4 are
  storage conventions; changing them later means a migration, so they are the costly ones to revisit.
- Follow-on work: the redaction path list (row 6) and the retention sweep (row 5) each need a test.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:50:01Z
