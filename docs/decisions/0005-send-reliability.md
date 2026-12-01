---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Send reliability: attempt records, per-step-type handling of ambiguous sends, classified errors

<!-- mz-gov:agdr start -->
agdr_id: agdr-send-reliability
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:38:25Z
<!-- mz-gov:agdr end -->

## Links

Part of: [Backend architecture](../design/0001-backend-architecture.md)

Depends on: ADR-0001 (execution substrate), ADR-0002 (wait correlation), ADR-0003 (automation model),
ADR-0004 (process topology), ADR-0006 (stack and toolchain)

## Context and Problem Statement

Every automation step that talks to Instagram is an HTTP call with real-world effects: a public
comment reply, a private reply (the first DM, addressed to the trigger comment), or a DM inside the
24h window. Meta's APIs have no idempotency key (research: Meta send §1). A worker can crash after
the request leaves and before the result is stored, and Meta can return code 1 / subcode 1357046
even when the send succeeded (§2). Exactly-once delivery is therefore impossible; the question is
which failure we accept per send. Meta also enforces rate limits (100 sends/s, 750 private replies/h
per account, BUC throttling), messaging windows (7 days for a private reply, 24h after the user's
last message) and an abuse warning (613/2018338) (§3; research: IG identity §2-3). How do we record
sends, resolve ambiguous outcomes, classify errors and pace calls?

## Decision Drivers

- Duplicate cost differs by send: a duplicate public reply is seen by everyone, a duplicate DM by
  one person, a lost DM costs the lead.
- Evidence differs by send: replies can be read back, DMs leave an echo webhook, a private reply has
  only its returned `message_id`.
- Failure shapes: worker crash, stalled worker with an expired lease, connection reset after the
  request was written.
- Platform enforcement: rate limits, messaging windows, abuse warnings; some outcomes cannot be undone.
- Reviewer legibility and cost: number of rules, tests and stored columns.

## Considered Options

Overall approach:

| # | Option | Public duplicate | Lost DM | Evidence needed | Rules / cost |
|---|---|---|---|---|---|
| 1 | Status quo: plain job retry, no attempt row | possible | rare | none; a lease expiry cannot be told from a never-started job | 1 rule, no new tables |
| 2 | At-least-once everywhere | possible | no | none | 1 rule, attempt row |
| 3 | At-most-once everywhere (`unknown`, stop) | no | possible | none | 1 rule, attempt row |
| 4 | Reconcile everywhere | rare | rare | reliable reads for every send (not available) | 1 rule, a read per send kind |
| 5 | Per-step-type policy (chosen) | no, except a stall past the lease (heartbeat-renewed) | rare | cheapest available per send | 3 rules, echo table, comment-reply read |
| 6 | Idempotency marker in message text, search for it | rare | rare | marker in text; replies and echoes return text | marker plus search for every send |

Per-send options for an ambiguous outcome:

| Send | Option | Duplicate | Lost | Verdict |
|---|---|---|---|---|
| `reply_comment` | A. read replies; no evidence, retry once | public duplicate if the read misses a landed reply | no | rejected |
| | B. read replies; no evidence, do not retry (`unknown`, continue) | no | missing public ack, visible | chosen |
| Private reply | A. retry; Meta likely refuses a second reply (UNVERIFIED) | mild: one extra prompt | possible, if the retry returns an unrecognized code | chosen |
| | B. at-most-once: `unknown`, keep the wait on the provisional igsid | no | possible (only if the send did not land) | rejected |
| | C. wait for an `is_echo` that matches | n/a | n/a | rejected: before binding, the recipient igsid is in general unknown and the prompt text is a shared template, so an echo cannot be attributed to one lead |
| `send_message` | A. echo reconcile, then retry | duplicate link DM possible | no | chosen |
| | B. Conversations API read (2/s, last 20 messages, own sends UNVERIFIED) | rare | rare | rejected: uncertain, and 2/s binds in a burst of ambiguous sends such as a Meta outage |
| | C. at-most-once | no | the link, so the lead | rejected |
| | D. echo, then Conversations read, then retry | rare | rare | rejected for now: adds an unverified API for the rare case; the fallback if the sandbox shows echoes are not delivered |

On `already_done`, private-reply A and B both keep the provisional igsid.

After an ambiguous outcome the job calls `fail(..., { runAt })`, which keeps the attempt, rather than
`reschedule`, which would give the attempt back and let a crash loop retry without limit.

Response to an abuse or volume warning (613, 368):

| Option | Further-enforcement risk | Leads lost while paused | Operator burden |
|---|---|---|---|
| (a) Human-gated pause until resumed | lowest | highest: unbounded, windows close meanwhile | someone must act |
| (b) Timed pause, then automatic resume | medium: resumes without a human looking at the warning | bounded by the pause | none |
| (c) Automatic rate cut with slow ramp-up | highest: keeps calling after Meta says to stop (research: Meta send §3) | lowest | none |

Chosen per subcode. 613/2018338 ("bothersome or abusive"), 368 and any unrecognized 613 subcode get
(a): the warning precedes restriction, restriction is permanent, and an unknown subcode is treated as
the worst case. 613/1996 ("inconsistent request volume") gets (b) plus (c): a 15 min pause, then half
the refill rate of both buckets for 24 h, with both starting from 0 when the pause lapses. It is a
pacing signal that our own buckets can answer, and a second 1996 within 24 h escalates to (a), which
bounds the risk of the automatic path. It is the one automatic resume; every other pause is human-gated.

Pacing of private replies:

| Option | Burst smoothing | 613/1996 risk | Cross-replica cost |
|---|---|---|---|
| Reactive only (react to errors and usage header) | none | highest | none |
| Rolling-hour count, reschedule at 700 | none: allows a burst up to the cap | medium | count query plus lock or margin |
| Fixed window counter | none: double burst at the boundary | medium | one atomic increment |
| Token bucket (chosen) | even spacing | lowest | one atomic row update |

Slot reservation (GCRA) would space a queue once instead of rescheduling every token-less job to the
refill time. At the stated demand (about 700/h or less per account) that churn is a few reschedules per
job and not worth a second mechanism.

## Decision Outcome

Chosen option: "Per-step-type policy" with two token-bucket pacers, because the sends differ in
duplicate cost and available evidence, and one global rule is wrong for at least one of them.

### One send path

Every outbound call goes through one engine function `send(stepExecution)`, with an attempt row: public
comment reply, private reply, in-window DM, and the validator retry prompt for `collect_input`. The
router never calls the platform port; it enqueues `send_retry_prompt` (ADR-0002), which runs this path as
an in-window DM. Send job kinds are exactly `execute_step`, `send_prompt` and `send_retry_prompt`
(ADR-0001).

Channel is chosen by the engine by position, not by step type: the first DM-sending step of a run goes
out as the private reply to the trigger comment, later DM steps are in-window DMs (ADR-0003 validates
definitions against this). The result transaction branches on `purpose`, not channel (step 3).

`step_executions` send columns (ADR-0001 owns the table): `id, run_id, step_id, cursor_seq, attempt,
channel (public_reply|private_reply|dm), status (in_flight|succeeded|failed|unknown), started_at,
rendered_text_hash, external_id, external_id_kind (comment_id|mid), recipient_igsid null, error_class
null, error_code null, finished_at`. Enumerated columns are `text` + `CHECK`, not Postgres `ENUM`.
`jobs.attempts` is the only retry counter (ADR-0001); `attempt` only records which try wrote the row.

### Attempt protocol

1. Window guard (below), with no Meta call; a failed guard still writes a `step_executions` row
   (`failed`, `error_class` `window_closed` or `expired`), so the runs view shows it. For `prompt` and
   `retry_prompt`, check that the wait is still `open`; if not, drop the send (ADR-0002's closer is a
   no-op on a closed wait, which also covers `onDead`). Then the pause re-check and a pacing token, in
   one statement (below): a private reply takes a `pr_tokens` token, every other send a `send_tokens`
   token. In one transaction insert `step_executions(status='in_flight', attempt=n, started_at)` and
   commit.
2. Call the adapter. The port reports the error phase: `before_write` (DNS failure, connection refused,
   connect timeout) or `after_write` (reset, socket hang-up, read timeout, 5xx without a Meta error body).
3. One result transaction, fenced by the job's `lease_token` (ADR-0001) and by `WHERE id = $id AND
   status = 'in_flight'`. Zero rows means a stale writer: discard the result and log it. Content depends
   on the send's `purpose`: `prompt` (`send_prompt`), `retry_prompt` (`send_retry_prompt`) or `step`
   (any other DM or reply step):
   - `prompt` success, including `already_done` and a success found by reconciling an `unknown` attempt:
     set `waits.prompt_sent_at`, enqueue `wait_timeout` at `prompt_sent_at + timeout`. The cursor stays
     on the `collect_input` step. If the send was a private reply with a `recipient_id`, bind the igsid
     first (ADR-0002: locks on both keys, alias row, `reroute_unmatched`); `already_done` has none, so
     it skips the rebind, keeps the provisional igsid and emits `wait_unbound` (ADR-0002).
   - `retry_prompt` success: record it. The timeout does not restart and the cursor stays.
   - `step` success: advance the cursor and enqueue the next step.
   - Terminal failure of a `prompt` or `retry_prompt` (`window_closed`, `permanent`, `expired`, job
     `dead`): the wait closes through ADR-0002's closer with `end_reason` `send_failed` or
     `window_closed`, the run ends `failed`, and the next wait is promoted.

Fencing and the rule `lease >= adapter timeout + commit margin` belong to ADR-0001. A stall longer than
the lease can still produce a second send; fencing keeps the database consistent, it cannot unsend.

An outcome is **ambiguous** when the job was reclaimed and found an `in_flight` row with no result, or
the call ended `after_write` without a definite answer, or Meta returned code 1 (including 1357046) or
code 2. The job never waits in-process. It records the attempt `unknown` and calls `fail(trx, token, err,
{ runAt })` (+60 s for DMs, +30 s for `reply_comment`; config), which keeps the attempt. The next claim of
the same job starts by reconciling its own latest `unknown` attempt (policy below): evidence takes the
success path of that purpose, otherwise a DM makes a new attempt row and `reply_comment` ends `unknown`
without resending. At most one resend without evidence per step: after it, later claims only reconcile
and never send. A step still without evidence is recorded `unknown` and treated as delivered, with an
alert: a prompt sets `prompt_sent_at` and starts its timeout, a DM step advances the run. A lead is
never failed for a send that probably landed, and a step reaches the user at most twice. Committed activation increments `jobs.attempts` (ADR-0001), so repeated activated attempts reach
`max_attempts` (5); repeated crashes before activation need not consume the budget. A job
that dies for another reason goes through its `onDead` (ADR-0001), which applies the same rule: a latest
attempt `unknown` is treated as delivered, and only no attempt or a known failure ends the wait and run.

### Policy per send

| Send | Ambiguous outcome is resolved by | Evidence | No evidence |
|---|---|---|---|
| `reply_comment` | at +30 s read `GET /{top-level-comment-id}/replies?fields=from,text,timestamp`, all pages (replies to replies attach to the top-level comment, so use `parent_id ?? comment_id`); match own account id, normalized text, Meta `timestamp >= started_at - 5 s`. A read error retries the read only; if the job dies, the step ends `unknown` and the run continues to its private reply | `succeeded` with that comment id | do not retry: row stays `unknown`, run continues |
| private reply | nothing to read; the next attempt of the same job sends again (new attempt row, new token) | "already replied" on the retry (10900 text; candidates 551 and 100/2534025 when they occur on a retry after an ambiguous attempt) is `already_done`: `succeeded`, `mid` unknown, igsid stays provisional (ADR-0002) | normal error classification |
| `send_message` (incl. retry prompt) | at +60 s the job reads `outbound_echoes` | echo with `recipient_igsid` = run's contact, same text hash, `sent_at >= started_at - 5 s`, unclaimed; claim it by setting `claimed_by_step_execution_id` (unique), `succeeded` with the echo's `mid` | one resend (at-least-once), then `unknown` treated as delivered |

Codes 1 and 2 are ambiguous for every send, so a DM that failed with code 1 or 2 also goes through the
reconcile read (one database query) before it is sent again. That premise, that code 2 can hide a landed
send, is UNVERIFIED; the cost of being wrong is one extra DB read and a +60 s delay.

Guarantees: no public duplicate from this path except a stall past the lease; a public ack can go
missing and shows as `unknown` in the runs view. A lost prompt is retried once. A prompt or link DM may
arrive twice after a crash with no echo, never more, and a step still without evidence after that is
treated as delivered with an alert. Another lead's identical echo cannot satisfy this send: the match needs this
contact and an unclaimed row. The 60 s and 30 s delays are config values; echo latency is measured in the
sandbox task.

### Echoes

For valid decoded `is_echo` events with a `text` field, the router stores an `outbound_echoes(mid UNIQUE, account_id, recipient_igsid,
text_hash, sent_at, claimed_by_step_execution_id UNIQUE null)` row indexed on `(account_id, recipient_igsid,
sent_at)`. An empty string is text and is stored; an absent `text` field is skipped because attachments and stickers cannot match a text send. A malformed decoded payload throws rather than being silently skipped. Echoes never create `unmatched` rows, never route to waits and never update
`contacts.last_inbound_at` (which would defeat the 24h guard). The reconcile read selects rows filtered
by `sent_at >= started_at - 5 s`, so an echo that arrived before the job ran counts. `self_ig_scoped_id`
events are dropped before matching. Rows live 7 days (ADR-0001 retention).

Text normalization, applied to our rendered text before `rendered_text_hash`, to echo text before
`text_hash`, and to reply text in the `reply_comment` match: Unicode NFC, trim, runs of whitespace
collapsed to one space. Whether Meta alters text otherwise (links, emoji, truncation) is UNVERIFIED;
the sandbox task compares sent and echoed text.

### Error classes

Values are stored as `text` + `CHECK` with exactly: `retryable, ambiguous, rate_limited, abuse_warning,
window_closed, already_done, permanent, expired` (the class names become the port contract; the design
doc's `step_executions` CHECK list carries `expired` too). Sources: Graph error guide, Messenger error
codes (research: Meta send §2). Code meanings beyond what research states are UNVERIFIED and are marked.

| Class | Codes | Scope | Action |
|---|---|---|---|
| `retryable` | `before_write` network errors; an unknown code on a 5xx that carries a Meta error body (UNVERIFIED that a body means nothing landed) | n/a | exponential backoff with full jitter via `fail`, max 5 attempts via `jobs.attempts` |
| `ambiguous` | `after_write` network errors, 1 (incl. 1357046), 2, lease-expiry with `in_flight` row | n/a | per-send rule above |
| `rate_limited` | 32, 613 rate subcodes (incl. 2534040), 80002, 80006 | account | set `accounts.sends_paused_until` from `estimated_time_to_regain_access` (default 5 min); `reschedule`, no attempt counted |
| | 17 (UNVERIFIED: user-level limit) | account | same |
| | 4 (UNVERIFIED: app-level limit), 341 (UNVERIFIED: application limit) | app-wide | set `sends_paused_until` on the `accounts` row with `account_id = '*'`, which claim and the send-time check read for every send kind; `reschedule`. The first migration seeds that row; account listings, resume and `subscription_check` exclude it, and only `sends_paused_until` is ever written on it |
| `abuse_warning` | 613/2018338, any unrecognized 613 subcode, 368 (UNVERIFIED: policy block) | account | `send_state = paused_abuse` and an alert; all account sends stop until a human resumes via the management API |
| | 613/1996 | account | `sends_paused_until = now + 15 min`; when it lapses both buckets start from 0 and both refill rates are halved for 24 h (`rate_factor`, `rate_until`); a second 1996 within 24 h becomes `paused_abuse` |
| `window_closed` | 10/2534022, 10/2018278, 10/2018108 | n/a | no retry; step fails, run ends failed with reason `window_closed` |
| `already_done` | 10900 text on a private-reply retry after ambiguity | n/a | `succeeded` |
| `permanent` | 551, 100/2534025, 200/2534041, 190 (also sets `reauth_required` and an alert), any other 4xx, a send for an account with no `accounts` row (plus an alert) | n/a | fail step and run; the code is logged and shown in the runs view |
| `expired` | `reply_comment` past 24h (below) | n/a | step fails; run continues |

Research lists 4, 17, 341 and 368 as "retry after waiting" codes. They are treated as throttles here
because retrying into a throttle extends it (research: Meta send §3), and 368 as an abuse warning
because its name in the Graph docs is a policy block (UNVERIFIED, sandbox cannot provoke it; revisit
from the surfaced-code log).

An unknown code on a 5xx that carries a Meta error body is `retryable`; the alternative, `ambiguous`,
is rejected because a body means Meta processed and answered the request (UNVERIFIED), and treating it as
ambiguous adds a reconcile read and a delay to every such error.

Unknown 4xx is `permanent`, surfaced, and revisited when the surfaced-code log shows a code that
should have been retried. Alternative: bounded retry (2), then `permanent`; rejected because an unknown
4xx is a rejection of this request, a retry repeats it, and extra calls feed Meta's abuse signals. After
an ambiguous private reply, "already replied" text takes precedence over the code class (551 and
100/2534025 are otherwise `permanent`). Every 613 subcode that is not 2018338 or 1996 and not a known
rate subcode is therefore `paused_abuse`, not a throttle; the sandbox task checks which subcodes occur.

### Pacing and guards

- Two token buckets in the `accounts` row, each taken by one atomic statement across worker replicas:
  `pr_tokens` (private replies; capacity 20, refill 700/h, Meta allows 750/h) and `send_tokens` (public
  replies, DMs, prompts; capacity 10, refill 2/s). Statement shape: `UPDATE accounts SET pr_tokens =
  least(20, pr_tokens + greatest(elapsed, 0)*rate) - 1, pr_refilled_at = $now WHERE ... AND (that
  value) >= 0 AND send_state = 'active' AND sends_paused_until is null or past AND no active
  '*' pause RETURNING`; `greatest` keeps a lagging worker clock from removing tokens. No row means no
  token or a pause: `reschedule(run_at)` to the next refill, or to the pause end, or +5 min when
  `send_state <> 'active'`; no attempt is counted. Every attempt row takes a token, retries and
  ambiguous ones included, none is refunded. Capacities and rates are config; the values are UNVERIFIED
  against Meta's per-endpoint limits and are tuned in the sandbox (burst probe below).
- One shared `send_tokens` bucket rather than one per endpoint: Meta's per-endpoint limits are
  UNVERIFIED, one bucket is one column pair and one rule, and the burst probe shows whether it needs
  splitting.
- Bucket arithmetic replaces the earlier premise that concurrency times call rate stays under 100/s.
  Per account, sends are bounded by the buckets: at most `10 + 2t` non-private-reply calls and `20 +
  0.19t` private-reply calls in any `t` seconds, whatever the number of replicas. Each worker runs at
  most 4 jobs at once (ADR-0004), so at most 32 calls are in flight app-wide with 8 replicas. The
  app-wide aggregate has no bucket; codes 4 and 341 and the `'*'` pause are its backstop.
- Reactive backstop: our count can drift from Meta's (other apps on the account). Any `rate_limited`
  class or an `X-Business-Use-Case-Usage` value of 90 or more (the maximum of the three percentages)
  sets `sends_paused_until` (`estimated_time_to_regain_access` when present, else 5 min). The claim query skips send jobs while the account or `'*'` is paused or
  `send_state` is `paused_abuse` or `reauth_required` (ADR-0001); step 1 re-checks it at send time, so a job claimed before a
  warning does not call Meta after it.
- Resume through the management API sets `send_state = active`, `pr_tokens = 0`, `send_tokens = 0` and
  the half rate on both buckets for 24 h (`rate_factor`, `rate_until`), so a backlog of every send kind
  drains slowly. The timed 1996 resume zeroes both buckets and applies the same half rate. Window guards run at send time, so
  sends whose window closed during the pause end `window_closed` or `expired`.
- Offboarding through the management API (`POST /account/offboard`, ADR-0008 row 13), called when a
  customer leaves, sets `send_state = offboarded` and, in the same transaction, disables every enabled
  automation of the account with `cancel_in_flight` (ADR-0003). The claim does not skip an `offboarded`
  account's jobs, so the cancelled runs' jobs drain as no-ops; a send that reaches step 1 first fails the
  token statement and reschedules +5 min, by which time its run is cancelled. Comments are recorded
  `account_inactive`, `subscription_check` stops because the account is not `active` (ADR-0008 rows 12,
  20), and every row is kept for history and retention. Resume sets `send_state = active` as above, with
  every automation still disabled until the customer enables it. No alert fires on offboarding.
- Alerts fire when an account enters `paused_abuse` or `reauth_required`.
- Window guard before every send attempt, retries and reschedules included: a private reply needs the
  trigger comment (`runs.trigger_comment_at`) younger than 7 days, a DM needs `contacts.last_inbound_at`
  within 24h. Both are Meta event times (the instant Meta gave, converted to `timestamptz`), compared with Clock times (ADR-0006) with
  the 5 s skew margin applied in the stricter direction. A failed guard is `window_closed`.
- A `reply_comment` older than 24h since the trigger comment, whether rescheduled by a pause or by a
  retry, is dropped as `expired` (a `failed` attempt row with no Meta call; the step fails, run continues as for `unknown`). Comment replies have no
  platform window; a public reply a day late reads as spam and is worse than none, and indefinite
  postponement behind a pause is not acceptable.
- Premise: private-reply demand per account stays under about 700/h, otherwise prompts queue for hours
  (the wait timeout starts at `prompt_sent_at`, so queueing does not eat the 24h clock; the cost is
  latency). Queue drain time per account is a metric.

### Consequences

Reversibility: policy tables, error classes, constants and guards are two-way (redeploy; `text` +
`CHECK`). Delivered messages, public comments and Meta enforcement actions are permanent, which is why
`abuse_warning` has a human gate and the ambiguity rules exist. The exception is 613/1996, which
resumes automatically at reduced rate and escalates to the gate on a second occurrence within 24 h; that
is the accepted residual enforcement risk.

- Good, because every ambiguous send has a stated resolution and the worst case per send is the
  least harmful one for it.
- Good, because evidence comes from data we already receive (echoes) or one read (comment replies), not
  from the 2/s Conversations API.
- Good, because throttles never burn attempts and an abuse warning stops all sends of the account at
  once, re-checked at send time.
- Good, because both buckets are one atomic update, safe across replicas, and bound the per-account
  rate whatever the replica count.
- Bad, because a prompt or link DM can arrive twice after a crash when no echo is seen (at most twice
  per step, then `unknown` is treated as delivered with an alert), and a duplicate prompt is possible if
  Meta accepts a second private reply.
- Bad, because a `reply_comment` with no evidence is never retried: the public ack can be missing, and
  that is visible only as `unknown` in the runs view.
- Bad, because the design depends on unverified Meta behaviors: the code returned for a second private
  reply, echo delivery for API-sent messages with matching text, the throttle code meanings, and the
  bucket values. If echoes are not delivered, every `send_message` ambiguity ends in a retry.
- Bad, because an `already_done` private reply has no `recipient_id`, so the wait keeps the provisional
  igsid (ADR-0002 residual risk).
- Bad, because a human-gated pause leaves prompts and link DMs queued until someone resumes, and leads
  whose window (24h for DMs, 7 days for private replies, 24h for public replies) closes during a pause
  are lost; they end `window_closed` or `expired` and are recorded, not retried. Open waits with an
  unsent prompt keep holding each user's slot, and under a `'*'` pause the same holds for every
  account's non-sending steps.
- Bad, because an unrecognized 613 subcode pauses the whole account even if it was a plain throttle.

### Affected components

| Component | Change |
|---|---|
| `accounts` (new) | `platform, account_id, send_state (active|paused_abuse|reauth_required|offboarded), sends_paused_until null, pr_tokens numeric, pr_refilled_at, send_tokens numeric, send_refilled_at, rate_factor, rate_until null, paused_reason`; one extra row with `account_id = '*'` for app-wide pauses, seeded by the first migration |
| `step_executions` | send columns above; `error_class` CHECK list includes `expired` |
| `runs` | `trigger_comment_at` (shared with ADR-0002) |
| `outbound_echoes` (new) | as above; one row per text-bearing bot DM echo adds ingest volume (ADR-0004), 7-day retention |
| Jobs (ADR-0001) | `jobs.account_id` NOT NULL for send kinds, claim skips paused accounts and the `'*'` pause and joins `accounts`, `claim` reserves without charging an attempt, activation increments `attempts`, `fail` accepts `runAt`, and `reschedule` refunds only an activated attempt; no separate reconcile job kind |
| Router (ADR-0002, ADR-0004) | echo branch above; `send_retry_prompt` instead of a direct send; records `account_inactive` for comments of `reauth_required`, `paused_abuse` and `offboarded` accounts and starts no run for them |
| Automation model (ADR-0003) | `inbox_events.routing_outcome` gains `account_inactive`; run creation skips inactive accounts |
| Platform port (ADR-0004) | `PlatformError {class, code, subcode, phase}`, `listCommentReplies` (fields `from,text,timestamp`), usage header on every result; the HTTP client never retries a POST itself |
| Registry (ADR-0003) | each entry declares `sends`; the engine maps `dm` to a channel |
| Management API | writes the `accounts` row (upsert) when an automation is first published for the account; shows and resumes `send_state` and offboards the account; runs view shows `unknown`, `expired`, `window_closed` (guard failures included, as attempt rows); alerts on `paused_abuse` and `reauth_required` |
| Design doc | data model includes the rows above |

`window_closed`, `expired` and `unknown` need terminal handling in each step type: only `collect_input`
has `onTimeout`, so a failed send ends the run `failed` with the reason, except `reply_comment`
`unknown`/`expired`, where the run continues.

### Confirmation

Contract tests with a fake platform that can succeed, time out after sending, reset after sending, return
1/1357046, return each error class, and emit or withhold echoes. Crash and stall tests per send.

- An ambiguous `send_message` with no echo is sent at most twice in total, then recorded `unknown` and
  treated as delivered with an alert; an unknown prompt then sets `prompt_sent_at`, an unknown DM step
  advances the run.
- A prompt resend for a wait that is no longer `open` is dropped without a Meta call.
- Another lead's identical echo during the 60 s window does not satisfy this send; the send is retried.
- A `send_message` failing with code 1 or 2 reconciles its latest attempt before sending again.
- `reply_comment` with no reply evidence is not retried and ends `unknown`; a read error retries the
  read only, and a dead job ends the step `unknown` with the run continuing to its private reply.
- The reply read targets the top-level comment when the trigger was itself a reply.
- A window guard failure writes a `failed` attempt row with `expired` or `window_closed` and makes no
  Meta call.
- A reply read pages through all pages and tolerates `timestamp` within the skew margin.
- 613/2018338, an unknown 613 subcode and 368 set `paused_abuse` and raise an alert; no send job runs
  until the management API resumes. 613/1996 pauses 15 min, halves the refill, and a second one within
  24 h pauses the account.
- A job claimed before a warning does not call Meta after it (send-time re-check, including the token
  statement's `WHERE`).
- Resume and the timed 1996 resume zero both buckets; all three send kinds drain at half rate for 24 h.
- Two concurrent workers take tokens from one bucket, for each bucket: total sends never exceed it.
- Codes 4 and 341 pause every account through the `'*'` row, including on a fresh database where the
  first migration seeded it; codes 17, 32 and 613 rate subcodes pause one.
- Comments of a `paused_abuse`, `reauth_required` or `offboarded` account are recorded `account_inactive` and start
  no run.
- Offboarding an account with live runs cancels them all, its queued send jobs complete as no-ops,
  no subscription check is enqueued for it, and resume makes it `active` with every automation still disabled.
- A send for an account with no `accounts` row fails `permanent` with an alert and does not reschedule.
- A connection reset after write is ambiguous; a connection refused is retried.
- A worker stalled past its lease yields one stale-writer discard and one advance.
- A throttled account pauses all send jobs until `sends_paused_until` without counting attempts.
- A `prompt` success for a `collect_input` step on the `private_reply` channel rebinds, sets
  `prompt_sent_at`, and leaves the cursor.
- A `prompt` sent on the `dm` channel (a later `collect_input`), a `send_retry_prompt` and an
  `already_done` prompt each leave the cursor on the step; the prompt cases enqueue `wait_timeout`, the
  retry prompt does not (it records the send and the timeout does not restart); the `already_done` case
  skips the rebind and emits `wait_unbound`.
- A `step` success advances the cursor; a terminal prompt failure closes the wait with `send_failed`.
- Retry prompts go through `send()` with an attempt row and the guard.

Pre-production sandbox task (all UNVERIFIED until done): the code for a second private reply; echo
delivery, latency and text fidelity for API sends; reading own reply right after a timed-out POST
(`fields=from,text,timestamp`, `parent_id ?? comment_id` as the read target, the `started_at - 5 s`
match window, ordering, pagination, lag); which 613 subcodes occur and whether any other
is a plain throttle; the meaning of 4, 17, 341 and 368 as Meta returns them; a burst probe of public
replies, DMs and prompts at and above the `send_tokens` capacity to find where Meta throttles; whether
Meta's usage numbers track our buckets.

## Pros and Cons of the Options

### Status quo: plain job retry

- Good, because nothing new to build.
- Bad, because a lease expiry is indistinguishable from a never-started job: public and DM duplicates
  with no trace.

### At-least-once everywhere

- Good, because nothing is lost and the rule is one line.
- Bad, because public replies can be duplicated in front of everyone.

### At-most-once everywhere

- Good, because nothing is duplicated.
- Bad, because a crash silently drops the link DM or the prompt.

### Reconcile everywhere

- Good, because it gives the fewest duplicates where reads are reliable, under one uniform rule.
- Bad, because private replies cannot be found before the user replies, and Conversations reads are
  2/s and uncertain.

### Per-step-type policy

- Good, because it matches each send's harm to its best evidence.
- Bad, because three rules, each needing tests, and several rest on unverified Meta behavior (the second
  private-reply code, echo delivery, throttle code meanings).

### Idempotency marker in text

- Good, because a marker would make matching exact.
- Bad, because a visible or zero-width marker degrades the customer's message and is fragile. Reply
  reads and echoes do return text, so exact text plus own account id plus time already gets most of
  the benefit.

## More Information

- Related ADRs: ADR-0001 (leases, fencing, jobs, `fail` with `runAt`, retention, `step_executions`
  table), ADR-0002 (binding, echo table use, `send_retry_prompt`, wait closer), ADR-0003 (step types,
  publish validation), ADR-0004 (router, port, priorities, worker concurrency), ADR-0006 (Clock).
- Research: Meta send (idempotency, error codes, rate limits, reconciliation) and IG identity
  (windows, echoes), as cited above.
- Revisit if: Meta adds an idempotency key, documents the second-private-reply error, or the sandbox shows
  echoes are not delivered for API sends (then adopt option D for `send_message`); or the surfaced
  unknown-4xx log shows a retryable code.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:38:25Z
- **Amendment** (D1 consistency pass: subscription_check account_id and listDead exclusion, counters pre-created at 0, dead unknown send treated as delivered, NUL stripped at ingest, text alignments): signed drmozg@2026-11-28T18:00:22Z
- **Amendment** (seventh: this service is Meta's webhook receiver, account-less dead jobs by operator script permanently, offboarded send_state with POST /account/offboard): signed drmozg@2026-11-28T19:31:53Z

- **Amendment** (ADR-0001 reservation/activation cross-reference): user approval 2026-12-01; written 2026-12-01T19:57:23Z by Codex (`gpt-6.1-terra`); trigger: user-approved governance proposal.
- **Amendment** (skip absent-text echoes): user selected this policy separately during U64 review on 2026-12-01; provenance clarified 2026-12-01T20:11:27Z by Codex (`gpt-6.1-terra`); trigger: user-confirmed echo behavior.
