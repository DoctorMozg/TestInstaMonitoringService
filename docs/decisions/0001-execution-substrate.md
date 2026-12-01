---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Execution substrate for automation runs: own Postgres tables and job queue

<!-- mz-gov:agdr start -->
agdr_id: agdr-0001
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:00:29Z
<!-- mz-gov:agdr end -->

## Links

Part of: [Backend architecture](../design/0001-backend-architecture.md)
Depends on: ADR-0002 (wait correlation), ADR-0003 (automation model), ADR-0004 (process topology), ADR-0005 (send reliability), ADR-0006 (stack and toolchain)

## Context and Problem Statement

An automation run is long-lived: it replies to a comment, sends a private reply asking for an
email, then pauses for up to a day until the user answers, and must survive deploys, crashes and
duplicate or out-of-order webhooks (research §2–3). Something has to persist run state, schedule
follow-up work and timeouts, and deliver "the user replied" to the paused run. Which substrate
holds run state and drives execution: our own Postgres tables and job queue, a durable-execution
engine (DBOS, Temporal), or a Postgres job library (pg-boss, Graphile Worker) under our own run
tables? "No durable substrate" is out: runs must outlive a process.

## Decision Drivers

- Race correctness: reply vs timeout, early reply, duplicate webhooks and a worker crash mid-step
  each need one explainable outcome.
- Correlation: a DM carries no reference to its comment or run, so every option needs our own
  `(platform, account, igsid) -> run` mapping (ADR-0002).
- Reviewer legibility: the take-home is graded on reasoning, so how much of the mechanism is
  visible in schema and queries versus library or engine internals.
- Operational footprint: processes, services and schemas beyond the one Postgres we already need.
- Toolchain fit: TS 7, Node type stripping, `erasableSyntaxOnly` (research: TS 7 deps).
- Exit cost: how much run state stays in our schema if the substrate changes.
- Extensibility: how new job kinds and payload changes reach in-flight work.
- Code we own: queue and recovery code we write and test ourselves.

## Considered Options

1. Own Postgres tables (`runs`, `step_executions`, `waits`, `jobs`) with a hand-written queue
   behind a `jobs/` module.
2. DBOS Transact (functional API), run state in DBOS workflows.
3. Temporal (self-hosted or Cloud), one workflow per run, signals for replies, timers for timeouts.
4. pg-boss under our own run tables.
5. Graphile Worker under our own run tables.

Option 1 is the inherited proposal and the default already written in CLAUDE.md; this review
re-examined it against options 2–5 instead of ratifying it.

## Decision Outcome

Chosen option: "Own Postgres tables with a hand-written queue behind `jobs/`".

Reply-vs-timeout and DM-to-run correlation sit in our tables under every option (the wait CAS and
the `(platform, account, igsid) -> run` mapping), so the engines' race-handling edge does not
outweigh their cost in legibility, footprint and exit cost for a service this size. Options 4 and 5
can enqueue inside our transaction too, so the difference from them is narrow. What we buy by owning
the queue: claim, lease and retry semantics are our SQL (a reviewer reads them in one file), one
connection path, a permanent `UNIQUE` dedupe key, and a claim that filters on our own columns (paused
accounts). What we pay: lease expiry, backoff, fencing, heartbeat and dead-lettering are ours to write
and test. Option 1 loses on race correctness to the engines (2, 3), which provide it. Against 4 and 5
it trades our lease and fencing code for library lease semantics we would have to re-verify against
ADR-0005's ambiguous-send handling.

### Option x driver

| Driver | 1 Own | 2 DBOS | 3 Temporal | 4 pg-boss | 5 Graphile |
|---|---|---|---|---|---|
| Race correctness | our CAS, tests | early `recv` buffered; in-workflow `send` exactly-once | signal vs durable sleep race handled; early signals kept | ours (wait CAS); queue is library | ours; queue is library |
| Correlation table | ours, same txn | ours, outside DBOS boundary unless in a step | ours | ours | ours |
| Legibility | schema + our SQL | engine internals | engine internals | library SQL | library SQL |
| Footprint | none new | DBOS tables | 7+ services or paid Cloud | pg-boss schema | `graphile_worker` schema |
| Toolchain | none | functional API only | SDK-owned bundling; TS 7 types UNVERIFIED | fine | fine, needs Node 22+ |
| Exit cost | swap `jobs/` behind the port; drain pending timers (up to 72 h) | rewrite engine as workflows; run state moves | rewrite engine as workflows; run state moves | run state stays; library schema and pending jobs to migrate; dedupe and lease semantics re-verified | same as 4 |
| Extensibility | new `kind` / `payload_v` discipline | patch or blue-green for in-flight workflows | patch or versioned workers for in-flight workflows | same as 1 | same as 1 |
| Code we own | queue (~500-700 lines) | glue | workflow + activities | glue + throttle | glue + flags |

### The queue contract (this ADR owns it)

Table `jobs`: `id, kind, payload jsonb, payload_v int, account_id null, first_released_at null,
priority int, run_at, attempts, max_attempts, attempt_started boolean NOT NULL DEFAULT false, status (queued|running|done|dead), lease_token uuid null,
lease_until null, dedupe_key text null UNIQUE, last_error, created_at, finished_at null` (`finished_at`
is Clock-written when a job becomes `done` or `dead`; the 7-day purges count from it, ADR-0008 row 21). `status` is `text` + `CHECK`,
not a Postgres `ENUM`. Send kinds are exactly `execute_step`, `send_prompt` and `send_retry_prompt`;
a `CHECK` on `kind` makes `account_id` NOT NULL for them, and every producer sets it. Two partial
indexes serve the two claim branches: `(priority, run_at) WHERE status = 'queued'` and
`(lease_until) WHERE status = 'running'` (reclaim). `account_id` is indexed for the pause filter.

Operations, all in `jobs/`, the only code that touches the table (no caller queries `jobs`). The
result operations take the caller's transaction, so a handler's state writes and the job transition
commit together:

| Operation | Behaviour | Consumers |
|---|---|---|
| `ingest(trx, inboxEvents)` | all `inbox_events` inserts of one webhook request and their `process_inbox` enqueues as one multi-row CTE statement (ADR-0008 row 16); the only write the webhook route makes (ack bound, ADR-0004) | api ingest |
| `enqueue(trx, job)` | `INSERT ... ON CONFLICT (dedupe_key) DO NOTHING RETURNING id`; a conflict returns "already enqueued", never raises, so the caller's state change is not rolled back | router, engine, management API (`cancel_runs`) |
| `claim(now, limit)` | `FOR UPDATE OF jobs SKIP LOCKED` over `status = 'queued' AND run_at <= $now` plus `status = 'running' AND lease_until < $now` (reclaim), `ORDER BY priority, run_at`; skips send kinds whose account has `sends_paused_until > now` or `send_state` is `paused_abuse` or `reauth_required`, or while the app-wide `'*'` row is paused (ADR-0005); `subscription_check` is also skipped while the `'*'` row is paused, so maintenance makes no Graph call during an app-wide throttle (ADR-0008 row 20). The filter is an anti-join (`NOT EXISTS` a pausing row), so a send job whose account has no row is claimed and fails `permanent` with an alert instead of stalling; sets a fresh `lease_token`, `lease_until = now + lease` and `attempt_started = false` without incrementing `attempts`, then checks that the stored payload has a valid version-stable envelope and a body field before dispatch or dead-marking; a malformed envelope or absent body takes precedence over an exhausted attempt budget, and an already exhausted job is marked dead | worker loop |
| `activate(trx, token)` | locks the reservation, checks id, token, `running` status, unstarted marker and unexpired lease using the Clock sampled after locking, and checks the worker `AbortSignal` (not a run cancellation-intent lookup); success atomically increments `attempts` and sets `attempt_started = true` once. Invoke the handler only after commit and a drain/deadline recheck | worker loop |
| `complete(trx, token)` / `fail(trx, token, err, { runAt? })` | fenced by id and lease token; 0 rows = lease lost, so the caller rolls back and logs at warn. `fail` keeps the activated attempt, applies per-kind backoff or explicit `runAt` (ADR-0005), and goes `dead` at `max_attempts`; transitions clear the marker | engine |
| `reschedule(trx, token, runAt)` | same fencing; moves `run_at` and refunds an attempt only if it was activated; `release` follows the same refund rule. The marker is cleared. `cancel_runs` continues through it with `now` on the same row and key | engine (throttle, ADR-0005, `cancel_runs`), router, `retention_sweep` (`worker/maintenance/`, ADR-0008 row 12) |
| `heartbeat(token)` | locks the row, samples time after the lock, and renews only an activated, unexpired lease with the same fencing when the worker’s `AbortSignal` is not aborted; stops after 5 min wall time per job (see Lease) | worker loop |
| `listDead(account)` / `retryDead(id)` | `listDead(account)` excludes `subscription_check`, internal maintenance watched by its own alert (ADR-0008 rows 13, 20). `retryDead` resets the same row to `queued`, `attempts = 0`, and clears `first_released_at`, `last_error` and `finished_at`, so the unique key never blocks a retry. It refuses send kinds: `onDead` has already settled their step (ended the run, or recorded the step `unknown` and moved on), so a resend is never automatic | management API |
| `purge(trx, now, limit)` | deletes up to `limit` `done` jobs, and `dead` `subscription_check` jobs, whose `finished_at < now - 7 days` (ADR-0008 row 21) | `retention_sweep` (`worker/maintenance/`) |
| `enqueueMany(trx, jobs)` | one multi-row `INSERT ... ORDER BY dedupe_key ON CONFLICT (dedupe_key) DO NOTHING`; the fixed order keeps concurrent producers from deadlocking | maintenance ticker (ADR-0008 row 12) |
| `liveJobsOfVersion(kind, payloadV)` | read-only: count of `queued` or `running` jobs of that kind and `payload_v`; the pre-deploy reader check | `app/migrate.ts` (ADR-0006) |
| `queueHealth(now)` / `subscriptionHealth(now)` | read-only: the queue gauges of the metric map, and per account with `send_state = 'active'` the `max(finished_at)` of its `done` `subscription_check` jobs (0 when none is retained) | metrics sampler (ADR-0008 rows 9, 20) |

Each kind may register `onDead(trx, job, now, postCommit)`, run in the transaction that marks the job `dead`; callbacks are flushed only after the outer transaction commits. Send
kinds use it to settle their step from its latest attempt, found by the job's `dedupe_key` (ADR-0008 row 14). If that attempt is
`unknown`, the step is recorded `unknown` and treated as delivered, with ADR-0005's alert: a DM step advances the run and a prompt
sets `prompt_sent_at` and starts its timeout. With no attempt or a known failure, `onDead` ends the wait and run (ADR-0002,
ADR-0005). A `reply_comment` step always ends `unknown` and the run continues to its private reply. `onDead` reads only a version-stable
envelope (`run_id`, `wait_id`, `account_id`, stored outside the versioned payload body) and the job's `dedupe_key`, so a job
that died on an unreadable payload still reaches `dead`.


### Coordinated protocol rollout

Stop and drain every old worker and prevent restart before applying `0002_job_attempt_started.sql`, which backfills legacy running rows as started. Start only new-protocol workers once the migration commits and check queue progress. Old and new claim implementations cannot overlap after backfill. To roll back, stop and drain the new workers first and assess outstanding leases and migration state. The marker prevents an unactivated reservation from consuming the last attempt; it cannot make activation atomic with handler execution or an external call.

Rules:

- Fencing: a stale holder's `complete`, `fail`, `reschedule` and step-result write affect 0 rows. The
  result transaction calls `complete` first, so the `jobs` row is locked before any state write, and
  the pre-send `in_flight` write is fenced the same way. A heartbeat that returns 0 rows aborts the
  job through its `AbortSignal`. The adapter may still be invoked with that signal; its contract
  requires abort before a platform write to reject before writing, but cannot retract an in-flight write.
- Claim guard: the claim filter is the first guard on paused accounts; `send()` re-checks
  `send_state` and `sends_paused_until` at send time (ADR-0005). A paused account therefore also
  stalls its non-sending `execute_step` jobs. This is accepted: a paused account's runs are
  not meant to advance. The app-wide `'*'` row pauses all send kinds the same way. An `offboarded` account (ADR-0005) is
  not skipped: its runs are cancelled, so its jobs drain as no-ops.
- Reservation and activation: an expired unstarted reservation is reclaimable without spending an attempt; an activated final attempt remains charged and is dead-marked when reclaimed. If dead marking or its hook fails in a recoverable savepoint and the outer claim transaction commits, the fresh lease remains for a later dead-mark retry; rollback of the entire transaction does not guarantee that lease persists. The exhausted attempt count prevents activation again. Attempts count committed activations, not proof that handler code ran: crash, lost commit acknowledgement, deadline or drain after activation can consume an attempt before handler invocation. Repeated pre-activation crashes can repeatedly reserve without consuming the budget; database fencing cannot retract a platform call.
- Lease: `lease >= adapter timeout + commit margin`. Defaults: adapter HTTP timeout 10 s, lease 60 s,
  heartbeat every 20 s for a running job. A handler that exceeds 5 min wall time is aborted through
  its `AbortSignal` and stops heartbeating, so it is reclaimed when the lease expires. No job blocks waiting for a webhook: after an ambiguous
  send the same job is retried later via `fail` with `runAt`, and reconciles its own latest `unknown`
  attempt first (ADR-0005).
- Poll loop: claim again immediately while a claim returns work; when idle, back off from 250 ms to
  2 s. Kind-to-priority map lives in `jobs/kinds.ts` with the payload schemas: `process_inbox` 0;
  `wait_timeout`, `reroute_unmatched` 1; `execute_step`, `send_prompt`, `send_retry_prompt` 2;
  `cancel_runs`, `subscription_check`, `retention_sweep` 3.
- One retry counter: `jobs.attempts` only. `step_executions.attempt` records which attempt wrote a
  row and never drives retries.
- Per-run exclusion: every run transition is
  `UPDATE runs SET cursor = ..., cursor_seq = cursor_seq + 1, version = version + 1 WHERE id = $1 AND version = $2`;
  0 rows means another worker moved the run and the step is a no-op.
- Isolation: CAS updates assume READ COMMITTED (the Postgres default). A serialization failure
  (SQLSTATE 40001) is treated as a lost CAS, not an error.
- Time: all comparisons take `$now` from the injected `Clock` as a bound parameter, and every
  timestamp column is written from it; SQL never calls `now()` (ADR-0006 owns the check script).
- Payload compatibility: payloads carry `payload_v`; claim checks the outer envelope and presence of
  the body, then the runner validates a known kind/version body with Zod before handler dispatch.
  A handler accepts the current and previous version. A breaking change, including a dedupe-key format change (keys are
  persisted), is a new `kind`. Migrations are expand-only during a deploy and run before new code
  starts; contract migrations ship one release later. Rollback safety is write-old, read-both: a
  release keeps writing the previous `payload_v` and only reads the new one; the release after it
  starts writing the new version. A reader for `payload_v = k` is removed only when a pre-deploy query
  (`liveJobsOfVersion`) finds no non-terminal (`queued` or `running`) job of that kind and version, because jobs held by
  paused accounts or long timeouts outlive several releases. The query runs in the pre-deploy step
  beside `pnpm db:migrate` and fails the deploy when it finds one.
- Unknown kind or version, missing handler, or invalid known-version body: when the reservation is
  not already exhausted, the runner releases it with `reschedule(+5 min)` and logs the reason, so a
  mixed-version rollout loses nothing. An exhausted row is dead-marked by claim before body parsing. `first_released_at` is set on the first release and cleared on
  any successful handling; 24 h after it the job goes `dead` with `last_error = unknown_payload_v` and
  an alert, and shows in `listDead`. ADR-0003's strict re-parse failures use the same release and cap.
  A fixture test replays payloads captured from the previous release.
- Graceful drain: on SIGTERM a worker stops dispatch and waits up to 25 s (adapter timeout plus commit margin, inside a 30 s termination grace). A claim returning after drain starts remains unactivated and expires; pending claims count against runner capacity. Unfinished activated jobs are reclaimed when their lease expires. The api closes Fastify after in-flight requests finish (ADR-0004).
- Retention: `retention_sweep` deletes in batches of 1000 rows per statement, so ingest never waits
  on a long delete. It removes `done` jobs older than 7 days, `outbound_echoes` older than 7 days and
  `inbox_events` older than 30 days, except `routing_outcome = 'unmatched'` rows (leads): kept 90
  days, then the whole payload is replaced with `{"text": "[redacted]"}` and the row stays (ADR-0007, ADR-0008 row 5). `dead` jobs are
  never purged, except `subscription_check`: its dead rows are deleted after 7 days, because the next
  15-minute bucket checks again and an old dead row has no recovery value (ADR-0008 row 13). The 30-day purge is permanent: replaying `inbox_events` is the recovery path for
  routing bugs inside that window, and Meta keeps no event history. Domain state is not purged. The
  sweep touches ADR-0002 (unmatched DMs), ADR-0003 (`routing_outcome` rows) and api ingest (a replay
  after day 30 is impossible). Uniqueness covers all rows, so once a `done` row is purged its key is
  free; long-lived idempotency lives in domain keys (`runs.trigger_key`, `runs.once_key`, ADR-0003).
- Dead jobs: a `dead` job logs an error line with `kind`, `dedupe_key` and `run_id` (if any), and is
  listed and retried through the management API when it belongs to an account; a dead job with no
  account (`retention_sweep`) is retried by an operator script that calls `jobs/retryDead`, found
  through its alert and error log, and no management route reaches it. A dead send job settles its step through `onDead`:
  a latest attempt `unknown`, or any `reply_comment` step, ends the step `unknown` and the run continues;
  otherwise the wait and run end (ADR-0005); `retryDead` refuses all send kinds (recovery is a new run). The safe
  rollback target is one release back (write-old, read-both covers one step only).
- Observability: `queueHealth` returns the oldest queued age per priority, the paused backlog and
  the age of the oldest `running` job; the sampler in `worker/maintenance/` exports them (ADR-0008
  rows 9, 17), and the claim loop records `jobs_claim_seconds` (see Revisit). The queued age counts
  claimable rows only (the claim predicate), and the paused backlog is a separate count.
- Prerequisite from ADR-0006: Kysely `forUpdate().skipLocked()` and `forUpdate().of('jobs')`. The
  `of` form is UNVERIFIED; check it with a compile and a Testcontainers query before the claim is
  written.

Dedupe keys. One logical intent = one key; each key carries whatever makes a legitimate second job
distinct (`cursor_seq`, `invalid_count`).

| kind | key | producer -> consumer |
|---|---|---|
| `process_inbox` | `inbox:<inbox_event_id>` | api ingest -> router |
| `execute_step` | `step:<run_id>:<cursor_seq>` | router, engine -> engine |
| `send_prompt` | `prompt:<wait_id>` | engine (`collect_input`, queued-wait promotion) -> engine |
| `send_retry_prompt` | `retry:<wait_id>:<invalid_count>` | router -> engine |
| `wait_timeout` | `timeout:<wait_id>` | engine (prompt send-success txn) -> engine |
| `reroute_unmatched` | `reroute:<wait_id>:<alias_id>` | engine (rebind txn) -> router |
| `cancel_runs` | `cancel:<automation_version_id>:<request_id>` (no batch component: the job is cursorless and continues on the same row) | api management -> engine |
| `subscription_check` | `subcheck:<account_id>:<15-min bucket>` | scheduler (`worker/maintenance/`) -> worker |
| `retention_sweep` | `sweep:<day>` | scheduler (`worker/maintenance/`) -> worker |

`cancel_runs` is cursorless (ADR-0003): each pass re-queries up to 100 active runs of the version whose `creation_seq` is at or below the durable intent's captured cutoff, cancels them and only their waits, and while covered live runs remain continues with `reschedule(trx, token, now)` on the same row and key. Run creation and cutoff capture serialize on the automation lock, so runs started after re-enable are untouched even when timestamps tie. The intent remains until successful settlement, including while the job is dead. A pass that cancels nothing while covered live runs remain calls `fail` instead of rescheduling (ADR-0008 row 7).

`step_executions` schema is owned here; ADR-0005 owns the send-protocol columns (`status`,
`external_id`, `error_class`, `recipient_igsid` and related).

Size: claim with reclaim, fencing, reschedule, dead-letter operations and heartbeat come to roughly 500-700 lines
with tests excluded. That is an estimate (UNVERIFIED; check against the merged `jobs/` module).
Absurd's TS SDK, a fuller Postgres durable-workflow library, is about 1,400 lines (research §2) and
bounds the estimate from above.

Assumed load: tens of jobs per second at most. UNVERIFIED; check with a load test on Testcontainers
Postgres. Pool split is ADR-0004's.

### Consequences

Reversibility: two-way door at migration cost. The queue implementation is swappable; the costly
commitments are the handler contract (enqueue in the caller's transaction, `dedupe_key` semantics,
CAS transitions), persisted payload and key formats, and draining future-dated jobs.

- Good, because a state transition and the job that acts on it commit or roll back together; no
  dual write to an engine.
- Good, because timeouts are ordinary jobs with a future `run_at`; the reply-vs-timeout race is
  settled by the closer's `UPDATE waits SET status = ... WHERE status = 'open'` (ADR-0002). This supersedes the
  timer-sweeper sketch in research §2.
- Good, because early replies need no buffering: the wait row exists before the prompt is sent, and
  unmatched DMs stay in `inbox_events` (ADR-0002).
- Good, because runs pin an immutable automation version (ADR-0003), so deploys do not change what
  an in-flight run means, provided job payloads and step handlers stay backward compatible for one
  release. The versioning cost the engines enforce moves here as discipline plus the fixture test.
- Bad, because we own lease expiry, backoff, fencing and dead-lettering, plus their tests.
- Bad, because polling (~200-500 ms per worker) adds DB load and latency; `LISTEN/NOTIFY` is the fix.
- Bad, because there is no history UI; `step_executions` and a runs view are the observability.
- Bad, because a swap is not a drop-in (see Fallback).

#### Affected components

| Component | Impact |
|---|---|
| `jobs/` | new; sole owner of the table, `finished_at` included |
| `worker/maintenance/` | the ticker, `retention_sweep` and the metrics sampler call `enqueueMany`, `purge`, `queueHealth` and `subscriptionHealth` (ADR-0008 rows 12, 17, 22) |
| engine, router | enqueue in transaction, pass `trx` to `complete/fail/reschedule`, roll back on 0 rows, use `reschedule` for throttles, `fail` with `runAt` for ambiguous sends |
| api ingest | `ingest(trx, inboxEvents)`: all inbox inserts of one request and their `process_inbox` enqueues in one statement |
| management API | enqueues `cancel_runs`; `listDead` / `retryDead` (refuses send kinds) |
| worker entrypoint, scheduler (`worker/maintenance/`, ADR-0004) | claim loop, heartbeat, graceful drain; scheduler produces `subscription_check` per account per 15-min bucket and `retention_sweep` per day |
| data model (design doc) | `jobs.account_id`, `payload_v`, `first_released_at`, `priority`, `lease_token`; `locked_until` becomes `lease_until`; `runs.version`; `step_executions` columns (the `waits` schema is ADR-0002's) |
| ADR-0002 | `send_prompt` at `collect_input` and queued-wait promotion; `reroute` key; `onDead` closes the wait |
| ADR-0003, 0005 | own dedupe-key derivation; `onDead`; claim filter and `reschedule`; strict re-parse release under the 24 h cap |
| ADR-0004 | priority map, poll backoff 250 ms to 2 s, 25 s drain inside a 30 s grace |
| ADR-0006 | Kysely `skipLocked` and `of('jobs')`, Clock check, pre-deploy payload query |
| CLAUDE.md | Stack line: runs, waits and `jobs` (outbox and timers) are our tables; fallback pg-boss or Graphile Worker is not a drop-in |

### Confirmation

Testcontainers Postgres tests, Clock injected:

- Two workers cannot activate the same reservation; an unstarted reservation, including a final available attempt, can expire and be reclaimed without charge. Successful activation increments `attempts` exactly once; exhausted activated attempts reach `dead` on reclaim.
- The reclaim branch uses its index (`EXPLAIN` on a table with many `done` rows).
- Fencing: a worker blocked past its lease cannot commit; only the reclaiming worker's result is
  recorded, the stale transaction rolls back and logs 0 rows. A heartbeat returning 0 rows aborts
  the job; an adapter invoked with an aborted signal rejects before a not-yet-started platform
  write, while an in-flight write cannot be retracted.
- A job enqueued in a rolled-back transaction never runs.
- Enqueue conflict returns "already enqueued" and the caller's state change still commits; a
  legitimate second job (`retry:<wait_id>:2`, `prompt:<wait_id>` for a promoted wait) is enqueued, an
  exact duplicate is not.
- Enqueue of a send kind with null `account_id` is rejected.
- `ingest` writes the inbox row and the `process_inbox` job in one statement; a duplicate platform event id enqueues nothing new.
- Unknown `payload_v` or `kind` is released with +5 min and not dead; with `first_released_at` older
  than 24 h it goes `dead` with `unknown_payload_v` visible in `listDead`; a successful handling
  clears `first_released_at`. Previous-release fixtures run.
- Reader removal is blocked while a non-terminal job of that kind and version exists.
- `release` and `reschedule` refund only activated attempts; `fail` keeps an activated attempt; `retryDead` resets to `queued` with `attempts = 0`; `onDead` runs in the marking transaction and its callbacks run only after commit. Concurrent, stale, expired or abort-signalled activation cannot double-charge; drain during claim or activation cannot dispatch; a failed dead hook remains retryable and rows with malformed envelopes become dead when marking succeeds. Migration tests cover fresh and legacy running rows.
- Claim skips send kinds of paused and `paused_abuse` accounts, and all send kinds while `'*'` is paused.
- A send kind with no `accounts` row is claimed and ends `permanent` with an alert.
- A cancel over 250 live runs cancels all 250 through `reschedule` on one row; a pass that cancels nothing while live runs remain calls `fail`.
- A job of a known send kind with `payload_v = current + 1` reaches `dead` through the cap and, with no attempt made, `onDead` still ends its run.
- A dead `send_message` job whose latest attempt is `unknown` records the step `unknown`, counts `send_unknown_delivered_total` and advances the run; a dead prompt job in that state sets `prompt_sent_at` and starts its timeout.
- `retryDead` on a send kind is refused; on another kind it clears `first_released_at`, `last_error` and `finished_at`.
- `listDead(account)` omits the account's `subscription_check` jobs.
- A handler past 5 min wall time is aborted and its job is reclaimed.
- Reply vs timeout on one wait leaves one outcome; two workers advancing one run: one wins the
  `version` CAS.
- A worker killed between `in_flight` and result takes the ambiguous-send path (ADR-0005).
- Retention deletes in batches of 1000 and keeps `unmatched` rows for 90 days.

## Pros and Cons of the Options

### Own Postgres tables with a hand-written queue

- Good, because each guarantee maps to a named constraint or query (`UNIQUE(dedupe_key)`, partial
  unique on open waits, CAS updates, `SKIP LOCKED` claim).
- Good, because there is no new dependency or TS 7 risk, and the claim can filter on any column.
- Bad, because queue edge cases (lease vs slow sends, retry storms, poison jobs) are ours.

### DBOS Transact

- Good, because it is MIT, Postgres-only, buffers early messages (`send` before `recv` is
  delivered) and in-workflow `send` is exactly-once.
- Good, because steps are checkpointed; the functional API works under type stripping (decorators
  do not).
- Neutral, because versioning is an enforced constraint: recovery resumes only workflows whose
  application version matches; the version defaults to a source hash (explicit pinning is
  UNVERIFIED, check the DBOS versioning docs). `DBOS.patch()` or blue-green draining handles waiting
  workflows; auto-upgrade is Enterprise. Temporal's patching and Worker Versioning (GA) are the same
  class of cost, so neither engine scores versioning as a pure pro or con.
- Bad, because `send` targets a workflow id, so our `(account, igsid) -> run` table sits outside
  DBOS's exactly-once boundary unless written in a step.
- Bad, because long waits keep the workflow resident in a worker (`suspend` is Enterprise); `recv`
  needs an explicit timeout (default 60 s).
- Bad, because run state lives in DBOS system tables, harder to present and query.

### Temporal

- Good, because a signal racing a durable `sleep` gives "reply or timeout" directly; signals sent
  before the workflow waits are kept in history; `signalWithStart` closes start-vs-signal races.
- Good, because it is the most production-proven engine, with a history UI and versioning tools.
- Bad, because self-hosting means 7+ services (or paid Cloud), a standing operational cost for a
  service this size.
- Bad, because workflow code is deterministic and bundled by the SDK (webpack + SWC); whether its
  `.d.ts` type-checks under tsc 7 is UNVERIFIED (research: TS 7 deps §1).
- Bad, because correlation still needs our own table, and run state is only readable through the
  engine, which moves the reasoning a reviewer should see into engine semantics.

### pg-boss

- Good, because it ships delayed jobs (`startAfter`), dedupe (`singletonKey`), retries, throttling
  and per-key FIFO, and enqueues in our Kysely transaction via `{ db: fromKysely(trx) }`.
- Bad, because `fromKysely` is per call and cannot be the constructor `db` while pg-boss runs its
  own migrations and supervision; two connection paths.
- Bad, because `singletonKey` dedupes per time slot, not permanently; lease and expiry semantics
  (`expireInSeconds`, retry defaults) are the library's, so ADR-0005's ambiguity reasoning must be
  redone against them.

### Graphile Worker

- Good, because `graphile_worker.add_job(...)` is SQL callable on our transaction connection, so
  enqueue is atomic with the state change (rollback discards the job; follows from Postgres, the
  docs do not say it).
- Good, because LISTEN/NOTIFY wake-up (~3 ms target) removes our polling cost; `pollInterval`
  2 s covers future-dated jobs and retries.
- Good, because `job_key` modes (replace, preserve_run_at, unsafe_dedupe) cover dedupe and
  debounce; it accepts an existing `pgPool`; Postgres >= 12; types fine under Node 22+.
- Bad, because a crashed worker's jobs stay locked up to 4 hours; faster recovery needs manual
  `force_unlock_workers` or paid Worker Pro, which our ambiguous-send path cannot wait for.
- Bad, because skipping is only by `flags` through `forbiddenFlags`, so throttled accounts need
  flags set at enqueue time and cannot be filtered by a column.
- Bad, because its tables are "not a public interface" and may change in minor versions; a running
  keyed job plus `replace` lets two run; `add_job` can return null under concurrent writers; no
  in-task snooze that skips an attempt.

## More Information

### Fallback

Neither pg-boss nor Graphile Worker is a drop-in for `jobs/`. Switching means migrating or draining
pending timeout jobs (up to 72 h ahead, the `collect_input` timeout maximum in ADR-0003, plus send
jobs held by paused accounts) and re-verifying ADR-0005's send handling. The preferred fallback is
pg-boss: Graphile Worker's 4 h crash lock cannot serve the ambiguous-send retry.

- pg-boss: `singletonKey` per slot is not a permanent `UNIQUE`, so permanent dedupe must move to a
  domain key or a ledger inside `jobs/`; no throttle-aware claim, so a replacement pacing
  mechanism is needed; lease semantics differ.
- Either library: lease renewal (`heartbeat`) and the in-transaction `onDead` hook must be emulated or re-verified.
- Graphile Worker: the 4 h crash lock and flags-only filtering are deltas; throttled accounts need
  flags set at enqueue; `reschedule` without attempts needs a workaround.

The `jobs/` port (ingest, enqueue, enqueueMany, claim, activate, complete, fail, release, reschedule, heartbeat, onDead, listDead, retryDead, purge, queueHealth, subscriptionHealth, liveJobsOfVersion) is what keeps a
swap bounded; callers must never query the table. Exiting to DBOS or Temporal means rewriting the
engine as workflows, keeping the run, wait and correlation tables, and running both substrates until
open waits drain (up to 72 h).

### Not shortlisted (research §2)

- Restate: server is BSL-licensed.
- Inngest: `waitForEvent` loses early events and resumes all waiters.
- Trigger.dev: checkpointing only on Cloud.
- Hatchet: lookback buffers early events, but it is another engine service to run, the same footprint objection as Temporal.
- BullMQ: Redis, a second datastore beside Postgres.
- Absurd: Postgres durable workflows, the packaged form of option 1 plus checkpointed steps; not
  shortlisted because its engine internals hide the claim and race logic a reviewer should read,
  the same legibility and exit-cost objection as option 2 (reasoning, UNVERIFIED against its docs).
  Used here as the size bound.
- Timer sweeper (a loop scanning waits for expiry): rejected, timers are jobs, so there is one
  scheduling mechanism instead of two.

### References

- Related ADRs: 0002 (wait rows, unmatched inbox), 0003 (immutable versions, trigger keys), 0004
  (api/worker roles, pools), 0005 (attempt rows, ambiguous sends, pacing), 0006 (Kysely,
  Testcontainers, Clock), 0007 (retention of collected values).
- Design doc: docs/design/0001-backend-architecture.md.
- Research: the automation-backend research report (§2) and the TS 7 dependency research (DBOS
  versioning, pg-boss transactional enqueue, Graphile Worker); both are cited as "research" above.
- Revisit if: oldest queued age (claimable rows only) at priority 2 stays above 60 s for 5 minutes, or p95 claim duration
  stays above 100 ms, at the assumed load (both thresholds are initial values, tuned on the load
  test); a long `paused_abuse` backlog makes the claim scan slow (the pause filter reads `accounts`
  per candidate row); or steps become long multi-call sagas where checkpointed workflows pay for
  their versioning cost.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation is present in this repository; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:00:29Z
- **Amendment** (dead `reply_comment` job ends the step `unknown`, run continues; aligns with ADR-0005): signed drmozg@2026-11-28T15:33:27Z
- **Amendment** (D1 panel follow-ups: migrate.ts in app/, dead subscription_check handling, ADR-0008 rows 15-19 and ingest batching, as applicable): signed drmozg@2026-11-28T16:11:23Z
- **Amendment** (D1 panel iteration 2: subscription_check health gauge and app-pause skip, jobs.finished_at and purge/enqueueMany/health operations, null step type rule, per-item decode policy): signed drmozg@2026-11-28T16:40:53Z
- **Amendment** (D1 escalation guidance: sampler-staleness and worker-absence alerts, insertable decode fallback and replay script, active-only subscription checks, jobs/ port leftovers): signed drmozg@2026-11-28T17:36:31Z
- **Amendment** (D1 consistency pass: subscription_check account_id and listDead exclusion, counters pre-created at 0, dead unknown send treated as delivered, NUL stripped at ingest, text alignments): signed drmozg@2026-11-28T18:00:22Z
- **Amendment** (sixth: disabled-only comments record no_match, migration wording aligned with ADR-0008, redaction/metrics/enqueue/per-account-pause text alignments): signed drmozg@2026-11-28T18:45:41Z
- **Amendment** (seventh: this service is Meta's webhook receiver, account-less dead jobs by operator script permanently, offboarded send_state with POST /account/offboard): signed drmozg@2026-11-28T19:31:53Z

- **Amendment** (reservation/activation protocol and coordinated rollout): user approval 2026-12-01; written 2026-12-01T19:57:23Z by Codex (`gpt-6.1-terra`); trigger: user-approved governance proposal.
