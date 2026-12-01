# Amendment: reserve and activate job attempts

**Status:** Accepted by the user on 2026-12-01 as part of the reviewed governance proposal. ADR-0001 records the approved protocol; this RFC preserves its rationale and rollout details.

**Proposed by:** Codex (`gpt-6.1-terra`), 2026-11-30 22:13 UTC, at the orchestrator's request.

**Amends:** [ADR-0001: Execution substrate](../decisions/0001-execution-substrate.md), specifically
the job columns, `claim`, `reschedule`, `heartbeat`, lease, drain and confirmation rules. This
does not change ADR-0005's handling of ambiguous platform sends.

## Problem

The original claim operation charges an attempt before the worker has started it. A claim can
finish while the worker is draining, or the worker can exit after the claim commits but before
dispatch. If that claim used the last attempt, the next worker can dead-letter the job without
that attempt ever reaching a handler. A compensating refund cannot be guaranteed if the process
or database becomes unavailable before the refund commits.

## Proposed change

- Add `jobs.attempt_started`, a non-null boolean defaulting to `false`. Migration 0002 marks
  existing `running` rows `true`: under the old protocol, their claims already charged an attempt.
- `claim` reserves an eligible queued job or expired running job under a fresh lease token and
  sets `attempt_started = false` without incrementing `attempts`. It checks the version-stable
  envelope and requires a body field; a malformed envelope or absent body takes precedence over
  an exhausted attempt budget. Jobs already at or above `max_attempts` are marked dead rather
  than handed to a handler. The runner validates a known kind/version body with Zod before dispatch;
  an invalid body, missing handler, unknown kind or unknown version takes the compatibility release
  and 24-hour cap path if the reservation was not already exhausted.
- Before invoking a handler, the worker activates the reservation in a transaction. Activation
  locks the job and checks its id, token, `running` status, unstarted marker and unexpired lease;
  it samples the injected clock after obtaining the lock and checks the worker `AbortSignal` before updating; activation does not look up run cancellation intents.
  A successful activation atomically increments `attempts` and sets `attempt_started = true`.
  It can succeed only once for that reservation. The handler starts only after the activation
  transaction commits and the worker rechecks its drain and lease-deadline state.
- An expired reservation that never activated is reclaimable without consuming an attempt.
  An activated final attempt remains charged; after lease expiry, claim dead-letters the exhausted
  job. If a recoverable dead transition or `onDead` hook failure rolls back to its savepoint and
  the outer claim transaction commits, the fresh lease remains for a later dead-mark retry. A full
  transaction rollback cannot guarantee that lease persists. The exhausted count prevents activation.
- `reschedule` and `release` refund an attempt only when `attempt_started` is true. Settlement,
  requeue and dead-letter transitions clear the marker. Heartbeat locks the row, samples time
  after the lock, and renews only an active, unexpired lease when the worker’s `AbortSignal` is not aborted.
- A drain stops new dispatch. A claim that returns after drain starts is left to expire without
  activation. The runner reserves capacity for pending claims, so overlapping polls cannot each
  dispatch the same available worker slots.

The counter now measures committed activations, not proof that handler code ran. A crash, lost
commit acknowledgement, deadline or drain after activation commits can still consume an attempt
before the handler starts. A database transaction cannot atomically commit with an external
platform call; fencing database writes cannot retract a call already sent. Retries and the
ambiguous-send reconciliation rules in ADR-0005 remain necessary. Repeated crashes before
activation can leave a job retrying reservations without consuming its attempt budget.

## Rollout and rollback

This migration and the new worker protocol must be deployed together; they are not safe with
old and new workers claiming concurrently. An old worker can claim after the backfill and charge
an attempt while leaving the new marker false. Use a coordinated stop-the-workers rollout:

1. Stop and drain every old worker; prevent old worker instances from restarting. The API may
   continue to enqueue while workers are stopped.
2. Run migration `0002_job_attempt_started.sql`. It backfills old running leases as started.
3. Start only new-protocol workers after the migration commits. Check worker health and queue
   progress; expired reservations and leases are reclaimed under the new rules.

Do not roll back to old workers alongside new workers. For a rollback, stop and drain all new
workers before starting the old version, and assess outstanding leases and the migration state
as part of the rollback procedure. The new marker by itself does not make mixed-version workers
safe. A separate mixed-version migration strategy is needed if uninterrupted worker rollout is
required.

## Confirmation

- A reservation abandoned before activation is reclaimable with its attempt count unchanged;
  its final available attempt can subsequently activate.
- Concurrent activation, a stale token, an aborted worker signal after a lock wait and lease expiry cannot
  charge a reservation twice or start a handler without successful activation.
- An exhausted job whose `onDead` hook fails stays eligible for dead-mark retry, not execution;
  malformed envelopes or absent bodies are dead-lettered when the marking transaction succeeds;
  a failed hook leaves the transition to be retried.
- Release and reschedule refund only activated attempts; a stale lease cannot settle a newer one.
- Drain during claim or activation does not dispatch a new handler after drain has begun.
- Migration tests cover both a fresh database and a database with old running leases. Deployment
  review verifies that no old worker can claim after the backfill.

## Sign-off

The user approved the proposed ADR-0001 and ADR-0008 amendments and rollout procedures on 2026-12-01. Proposed by Codex (`gpt-6.1-terra`); the prior decision history remains in ADR-0001.
