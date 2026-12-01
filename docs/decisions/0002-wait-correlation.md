---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Correlating DMs to waiting runs: one open question per user, newer questions queue

<!-- mz-gov:agdr start -->
agdr_id: agdr-govern-wait-correlation
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:01:52Z
<!-- mz-gov:agdr end -->

## Links

Part of: [Backend architecture](../design/0001-backend-architecture.md)
Depends on: ADR-0001 (execution substrate), ADR-0003 (automation model), ADR-0004 (process topology), ADR-0005 (send reliability), ADR-0006 (stack and toolchain)

## Context and Problem Statement

A run pauses at a `collect_input` step ("What's your email?") and resumes when the user's DM
arrives. An Instagram DM webhook carries only `sender.id` (the IGSID), the account, a `mid` and
the text; it references neither the comment nor the run (Meta webhook docs, see More Information).
Webhooks are at-least-once, unordered, and the user can reply within seconds of the prompt. Two
automations on different posts can each want an answer from the same user at the same time. How do
we map an inbound DM to exactly one waiting run, and what happens when a second run wants to wait on
a user who already has an open question?

**Load-bearing assumption (UNVERIFIED): the comment webhook's `from.id` equals the messaging IGSID.**
Meta documents the private-reply response `recipient_id` as the IGSID but never states that
`from.id` equals it, a forum report says they can differ, and the self-messaging doc shows the two
namespaces differ at least for the account itself. A second premise rides on it: one user keeps the
same `from.id` across comments. If the first is false, a wait keyed on `from.id` is unreachable by
the user's DM until the real IGSID is bound. If the second is false, aliases stop deduplicating
users. The design stays correct in the first case (aliases, rebind, re-route) and degrades visibly
in the second. Verification task: in the sandbox, comment from a second test account, record
`from.id`, let the private reply go out, compare it with `recipient_id` and with the `sender.id` of
the reply DM; repeat with two comments from one account and under both login types. ADR-0005's
manual sandbox pass runs it. Until then treat the alias path as the expected path, not an edge case.

**Second premise (UNVERIFIED): a DM sent after the next prompt's send attempt started answers that
prompt.** The timestamp rule cannot tell a late follow-up to the previous question from an answer to
the new one. The 30 s quiet period applies to promoted waits only (a run's own next `collect_input`
prompts at once); it shrinks that window for them and does not close it. D-wrong and the
Consequences are stated against this premise. Check in the sandbox pass: Meta's `timestamp` on a
redelivered webhook equals the original, and an in-window DM sent after a private reply to a different
comment by the same user does not break an open wait.

## Decision Drivers

- D-race: correctness under races (early reply, reply vs timeout, parallel DMs, duplicate webhooks,
  two automations asking one user, crash mid-send).
- D-wrong: an answer is not applied to the wrong question, within the premise above.
- D-lead: leads are kept; an inbound DM either resumes a run or is stored, visible and retained.
- D-delay: delay before a second question is sent, and whether its public "Sent you a DM!" reply
  matches what the user sees.
- D-plat: after a private reply the business cannot message again until the user replies; a private
  reply must go out within 7 days of the comment.
- D-legible: the rule fits in one sentence for a reviewer.
- D-ext: new platforms, triggers and step types need no change to the rule.

## Considered Options

Correlation key (combined with every clash policy below):

- K1. `(platform, account_id, igsid)` with `igsid` = the comment's `from.id`, never rebound.
- K2. Same key, but `igsid` starts as the alias-resolved `from.id` and is rebound from the send
  response's `recipient_id`; `from.id` is kept separately and never changes. **(chosen)**
- K3. Key on a `comment_id` placeholder; set `igsid` only from `recipient_id`.

Policy when a second run wants to wait on a user who already has an open wait:

1. Supersede: the newer wait closes the older one; the older run ends.
2. Queue: the newer wait is stored `queued`, its prompt is not sent until the open wait closes;
   promotion is FIFO per user. **(chosen)**
3. Reject: the newer run skips its `collect_input` (ends via `onTimeout`) at once.
4. Fan-out: several open waits, each DM goes to every waiter (Inngest-style).
5. Content routing: the DM goes to whichever waiter's validator accepts it.

Also considered and rejected, one line each:

- Queue the whole run at trigger time: this holds back the public reply until the user's slot frees,
  so the reply is truthful but late; queueing at the wait (chosen) posts "Sent you a DM!" at once,
  and it may then sit before days of silence. We accept that because the public reply is the visible
  acknowledgement the commenter expects promptly, and one mechanism then also covers a later
  `collect_input`. Whole-run queueing also delays steps that need no answer. Its
  premise (user known before any send) is the same one K2 uses, so that is not a differentiator.
- Priority-based supersede (higher `automations.priority` wins): still ends a run and still credits a
  scrolled-up answer to the newer question.
- Several open waits with a deterministic pick (Camunda-style oldest or newest): the pick can be
  wrong for the DM, and which wait wins is invisible to the user.
- A surrogate `contact_id` key: the lock key never changes, so there is no re-key and no alias
  re-read. But every inbound DM needs a lookup, and a contact-merge path is needed for the same
  IGSID-to-person mapping that aliases already provide.

### Options against drivers

`+` meets, `~` partly, `-` does not. Policies assume K2.

| | D-race | D-wrong | D-lead | D-delay | D-plat | D-legible | D-ext |
|---|---|---|---|---|---|---|---|
| K1 | ~ unreachable if IDs differ | + | ~ no recovery | + | ~ same private-reply limits as K2 | + | ~ same IG-shaped key as K2 |
| K2 + aliases | + via rebind and re-route | + | + | + | + | ~ extra table and job | ~ key is IG-shaped, but `platform` is in it |
| K3 | ~ clash check blind before bind | ~ two prompts can go out before the bind | ~ same blindness loses the clash check, not the lead | + | + | ~ placeholder then bind | ~ same |
| Supersede | + | - scrolled-up answer | - older lead ends | + | + | + | + |
| Queue | + | ~ within the premise | ~ bounded, see below | - up to cap x timeout | + | + | + |
| Reject | + | + | - | + | + | + | + |
| Fan-out | + | - | + | + | + | ~ | + |
| Content routing | ~ overlapping validators race | ~ | + | + | + | - | ~ |

## Decision Outcome

Chosen: key K2 with aliases, policy Queue. Rule in one sentence: **a user is asked one question at
a time; later questions wait their turn.**

This reverses the proposal, which chose Supersede and a `from.id` key. Supersede ends the older
run's lead and, when the user scrolls up and answers the older question, credits the answer to the
newer one. A `from.id` key fails every reply if the IDs differ.

Supersede's real upside is that the newer prompt goes out at once and matches the "Sent you a DM!"
comment already posted. Queue gives that up: the second prompt waits for the first wait to close,
which takes up to `collect_input.timeout` (24 h default, capped at 72 h by ADR-0003) plus prompt lag.
With the queue cap of 3 the worst case is 3 x (72 h + lag); with the default timeout it is about 72 h.
A private-reply prompt is further bounded by the 7-day guard. A customer can see a public "Sent you
a DM!" and then days of silence. We accept this to keep answers unambiguous.

Queue beats Reject on D-lead only: Reject drops the second automation's lead outright, Queue keeps
it. D-lead outweighs D-wrong, D-delay and the extra states because a dropped lead is a lost business
outcome, while a delayed one is recoverable. That holds only if Meta allows a second private reply to a user who has not answered (UNVERIFIED,
sandbox pass); if it limits private replies per user, promoted first prompts fail and Reject is the
better policy.

K2 beats K3 because K3 cannot enforce one open wait per user before the first send returns: two
comments from one user in the viral window both create placeholder waits and both prompts go out.
K2 uses `from.id` (via aliases) as best-effort identity from the start, so the clash check works
whenever the premise holds and costs one rebind when it does not.

Leads survive unless one of these happens: the 7-day private-reply guard, the 24 h DM window guard,
the queue cap, invalid-answer exhaustion, or a terminal send failure. Each ends the wait in a
recorded terminal state (`expired` with an `end_reason`, or `cancelled`) that the runs view shows
apart from `timed_out`, which means only "user did not answer in time". A DM that matches no open
wait is stored `unmatched`, kept 90 days, then its whole payload is replaced with `{"text": "[redacted]"}` (ADR-0001's
retention sweep, ADR-0008 row 5).

### Rules this ADR owns

Identity:

- `runs.trigger_author_id` = the comment webhook `from.id`. Written once, never updated. ADR-0003's
  per-post once-key uses it.
- `runs.contact_igsid` and `waits.contact_igsid` = the messaging IGSID: the alias-resolved key at
  creation, rebound from `recipient_id`.
- `account_id` is the webhook `entry.id` for both comments and DMs (UNVERIFIED against
  `recipient.id`; the sandbox pass confirms it, and a fixture test pins it).
- `contact_aliases(id, platform, account_id, comment_author_id, igsid)`, with `comment_author_id`
  UNIQUE per account, is written when a rebind sees `recipient_id` differ from the key. Every trigger resolves `from.id` through it before locking or
  opening a wait, so the lock key, the unique-index key and the router key are one value. Aliases are
  a cache the next rebind relearns, so dropping the table loses nothing permanent.
- The per-user advisory lock `pg_advisory_xact_lock(hash(platform, account, key))` is taken on the
  resolved key. Inbound DMs lock `sender.id`. Every path that opens, queues, closes or promotes a
  wait takes the lock of the key, then re-reads the alias (or the wait's key) and, if it changed,
  restarts the transaction.
- Rebind runs in the send-success transaction of the wait's prompt (ADR-0005). It locks the old and
  new key in sorted order and reads the new key first. If the new key already holds an `open` wait
  (`from.id` is not stable per user), it writes no alias and does no re-key: the wait keeps its
  provisional key, an error is logged and a `wait_unbound` metric fires; behaviour for that wait is
  K1. The send result still sets `prompt_sent_at` and enqueues `wait_timeout`, so the wait times out
  on its old key. Otherwise it re-keys every `open` or `queued` wait of the old key in that account,
  and their runs, not only the wait being bound; inserts the alias with `ON CONFLICT DO NOTHING` (if
  a different `igsid` is already stored for that `comment_author_id`, it keeps the stored one, counts
  `wait_unbound`, alerts and never raises inside the result transaction); and enqueues `reroute_unmatched` (dedupe
  `reroute:<wait_id>:<alias_id>`). The router consumes that job; the send path never calls the
  router. Without the full re-key a queued wait would keep the provisional key and never promote.

Waits:

- `waits(id, run_id, step_id, platform, account_id, contact_igsid, prompt_kind, status, queued_at,
  opened_at, prompt_sent_at null, timeout_at null, invalid_count, end_reason null)`.
  `prompt_kind` is `private_reply` (a run's first DM, sent as the reply to the trigger comment) or
  `dm` (a later in-window DM). `status` is `text` with a `CHECK`, never a native `ENUM`, one of
  `queued | open | satisfied | timed_out | cancelled | expired`. A partial unique index on
  `(platform, account_id, contact_igsid) WHERE status = 'open'` enforces one open wait per user.
  The proposal's `waits.attempts` and `waits.expires_at` are removed: attempts live in
  `step_executions` and `jobs.attempts`, and the deadline is `timeout_at`.
- Opening: `collect_input` runs in one transaction that resolves the key, takes the lock, then
  inserts the wait `open` (set `opened_at`, enqueue `send_prompt` with `account_id`, dedupe
  `prompt:<wait_id>`) if the
  user has no open wait, else inserts it `queued` with `queued_at`. The step job completes and the run
  stays on that step. Opening a wait also sets `runs.contact_igsid` to the resolved key, so a run
  created before a rebind never sends to a stale id. If three waits are already queued (counted over the re-keyed set), it inserts
  `expired` with `end_reason = queue_full` and ends the run via `onTimeout`. The prompt job drops the
  send if the wait is not `open`.
- One closer in module `waits/`, imported by `routing/` and `engine/`, ends every wait. It sets
  status and `end_reason`, ends or advances the run and promotes, in one transaction under the user
  lock. `end_reason` values: `answered`, `timed_out`, `invalid_exhausted`, `send_failed`,
  `window_closed`, `window_guard`, `queue_full`, `cancelled`, `policy_migration`. Routers and jobs that meet an already
  closed wait do nothing.
- Timeout counts from the prompt send, never from `opened_at`. The result transaction of a `prompt`
  send (ADR-0005) sets `prompt_sent_at` and `timeout_at = prompt_sent_at + timeout` and enqueues
  `wait_timeout` (dedupe `timeout:<wait_id>`). This holds for `already_done` and for an `unknown`
  attempt later reconciled as sent, and for `dm` prompts as for `private_reply` ones. A successful
  `retry_prompt` send is only recorded: it never enqueues `wait_timeout`, the timeout does not
  restart and the run cursor stays on the step. `wait_timeout` does CAS `open -> timed_out` through the closer and is a no-op if the wait is
  closed.
- Terminal failure of a `prompt` or `retry_prompt` send (`window_closed`, `permanent`, `expired`, or
  the job going `dead`, via ADR-0001's `onDead(trx, job, now, postCommit)` hook) goes through the closer: the wait
  becomes `expired` with `end_reason = send_failed` or `window_closed`, the run `failed`, and the next
  queued wait is promoted. A prompt that is unsent because the account is paused leaves the wait
  `open`; the send-time guard ends it when its window passes. Metric `prompt_send_lag` fires on
  `prompt_sent_at IS NULL AND opened_at` older than 1 h (starting value, to be tuned). All business
  time comes from the injected Clock bound as a SQL parameter (ADR-0006).
- Inbound DM: lock `sender.id`, find the open wait for it. Accept only if the DM's Meta timestamp is
  at or after the `started_at` of the earliest attempt of the wait's prompt, minus the skew margin
  (5 s default). If the prompt has not been attempted, or the DM is older, store the inbox row as
  `routing_outcome = 'unmatched'`. An accepted DM is validated: valid -> closer with `answered`, the
  value goes into the run context and the next step is enqueued; invalid -> increment `invalid_count`
  and enqueue `send_retry_prompt` with `account_id` (dedupe `retry:<wait_id>:<invalid_count>`), or at the step's limit
  apply `onInvalidExhausted` through the closer with `invalid_exhausted`. `retryMessage` goes through
  ADR-0005's send protocol; the router never calls the platform.
- Promotion: whenever a wait closes, the closer promotes the oldest live `queued` wait of the
  user's resolved key, skipping waits of `cancelled` runs. It applies the guard for the wait's
  `prompt_kind`: for `private_reply`, 7 days from `runs.trigger_comment_at` (the IG Comment `timestamp`, normalized
  on write); for `dm`, 24 h from
  `contacts.last_inbound_at`. A wait failing its guard becomes `expired` (`end_reason =
  window_guard`), its run ends via `onTimeout`, and promotion continues. A promoted wait is opened
  (`opened_at`) and `send_prompt` is enqueued with `run_at = now + 30 s`, a quiet period for promoted waits only so a
  follow-up to the previous question arrives before the new prompt's attempt and is rejected by the
  timestamp rule. The 30 s is config, not a guarantee: a follow-up sent after that attempt started is
  assumed to answer the new prompt (second premise above). Promotion is also the default exit when a
  policy changes. If a policy change ends waits instead, the `onTimeout` branch records
  `end_reason = policy_migration`.
- Cancel: `cancelled` is produced by ADR-0003's `cancel_runs`, which works one user key per
  transaction (lock, cancel that key's waits, promote the next live wait).
- Echoes (`is_echo`) and `message_edit` events never touch waits, `unmatched` rows or
  `last_inbound_at`. Echoes with text, including empty text, go to ADR-0005's echo table; echoes
  without text are skipped. `message_edit` is logged and ignored, since
  the original DM already counted.
- Re-route: `reroute_unmatched` replays `unmatched` DMs from the bound IGSID in Meta timestamp order,
  only those at or after the prompt's accepted time, through the normal inbound path. It validates
  first and sends at most one retry prompt, and only if no replayed DM is valid; the first valid one
  wins. Rows it routes leave `unmatched` and fall under the normal 30-day sweep.
- A run's own later `collect_input` queues behind other runs' waits like any other. Letting it jump
  the queue would break the one-sentence FIFO rule and could starve another run's queued
  `private_reply` wait toward its 7-day guard, so it is not done; the cost is interleaved
  conversations, and a mid-conversation `dm` prompt that waits past 24 h ends `expired`. See Revisit.
- If a wait stays on a provisional key because `recipient_id` was never captured (crash mid-send, or
  an ambiguous send ADR-0005 resolves as already done), the user's reply is `unmatched` and the wait
  times out visibly, provided the two IDs differ; if they are equal the reply still routes and
  `wait_unbound` is a false alarm on `already_done`. A warning and `wait_unbound` metric mark it.

### Affected components

- ADR-0001 (execution substrate): owns the `waits` and `jobs` tables. Job kinds `send_prompt`,
  `wait_timeout`, `reroute_unmatched` (priority 1), `send_retry_prompt`; dedupe keys above. The
  `send_prompt` and `send_retry_prompt` enqueues carry `account_id`. Send kinds
  register `onDead` to run this ADR's terminal-failure close in the transaction that marks the job
  dead. The `retention_sweep` exempts `routing_outcome = 'unmatched'` rows from the 30-day delete,
  keeps them 90 days, then redacts their text.
- ADR-0003 (automation model): once-key built from the immutable `trigger_author_id`;
  `runs.trigger_comment_at`; `collect_input.timeout` capped at 72 h; DM `routing_outcome` values `answered`, `invalid`,
  `unmatched` (ADR-0003 owns the `CHECK`); `cancel_runs` works one user key
  per transaction and promotes the next live wait. Needs the test "cancelling A's open wait promotes
  B's queued wait for the same user". Runs view states.
- ADR-0004 (process topology): router runs in the worker; add a `waits/` row to the import matrix
  (imported by `routing/` and `engine/`); `reroute_unmatched` keeps the routing-to-engine direction.
- ADR-0005 (send reliability): its result transaction must branch on purpose (`prompt`,
  `retry_prompt`, `step`) as specified above: a `prompt` success, including `already_done`, sets
  `prompt_sent_at` and enqueues `wait_timeout`; terminal failure of a prompt calls the closer; the
  rebind runs there under the user locks; window guards for both prompt kinds. A `retry_prompt`
  success must only be recorded: it enqueues no `wait_timeout` and does not restart the timeout.
  The sandbox pass covers the identity checks here (including `account_id` as `entry.id`), whether a
  second private reply to a non-responding user is allowed (UNVERIFIED), and an in-window DM sent
  after a private reply to a different comment by the same user.
- ADR-0007 (collected values and retention): `unmatched` DM text follows the same 90-day-then-redact
  rule as collected run values.
- Design doc docs/design/0001-backend-architecture.md (data model), versus the proposal: wait status
  `superseded` removed; `queued`, `cancelled`, `expired` added; `waits.attempts` and
  `waits.expires_at` removed; waits gain `prompt_kind`, `queued_at`, `opened_at`, `prompt_sent_at`,
  `timeout_at`, `invalid_count`, `end_reason`; runs gain `trigger_author_id`, `trigger_comment_at` and
  `end_reason`;
  new table `contact_aliases`.
- `contacts`: `last_inbound_at` is written under `sender.id`; promotion reads it.
- Runs view: show `queued` waits, `unmatched` DMs and end reasons.

### Consequences

- Good, because there is only ever one open question per user. An answer can belong to two runs only
  when a follow-up to the previous question is sent after the next prompt's attempt started; the
  lock, the timestamp rule and the 30 s quiet period (promoted waits only) narrow that window but do
  not remove it.
- Good, because both leads survive a clash in the usual case; the second question is delayed.
- Good, because every race reduces to one per-user lock plus compare-and-swap on `waits.status`.
- Good, because the immutable `from.id` and the alias table keep the dedupe key stable and make a
  wrong guess about `from.id` recoverable.
- Bad, because the second prompt can be delayed 3 x (72 h + lag) at most, about 72 h at the default
  timeout, while its public reply is already posted.
- Bad, because queueing adds `queued`/`expired` states, a promotion path, aliases and a re-route job
  that need tests.
- Bad, because the lock rule spans several writers (router, send-result transaction, closer); a
  missed lock or alias re-read reintroduces the races.
- Reversibility: two-way door, reversible by migration with no data loss. Changing the clash policy
  means settling existing `queued` and `open` waits (promote, or end via `onTimeout`); allowing
  parallel waits drops the partial unique index. Reversing K2 means recomputing keys from
  `trigger_author_id`, dropping `contact_aliases`, removing the rebind from ADR-0005's result
  transaction, and draining `reroute_unmatched` or keeping a no-op handler for one release. Not
  reversible under any option: sends already delivered, unmatched DM text after its 90-day
  redaction, and runs ended via `policy_migration`.

### Confirmation

Concurrency suite (Testcontainers, injected Clock):

- reply before the prompt send is recorded: matched to the open wait;
- reply and timeout racing leave exactly one terminal state;
- two automations, one user: second `queued`, promoted when the first closes, `send_prompt` enqueued
  30 s later and sent only then;
- `recipient_id != from.id`: wait rebinds, alias written, an earlier `unmatched` DM is re-routed;
- IDs differ and a second comment arrives before the first send returns: its wait is `queued` on the
  provisional key, is re-keyed by the rebind, counts toward the queue cap, and is promoted when the
  first wait closes;
- IDs differ, second comment from the same user after the rebind: resolves via alias, is queued,
  no second open wait, no unique-index violation in the result transaction;
- rebind target key already holds an `open` wait: no alias, no re-key; `prompt_sent_at` set,
  `wait_timeout` enqueued, the wait times out on its old key, alert fires;
- alias insert hits a stored different `igsid`: stored one kept, `wait_unbound` counted, no error
  raised in the result transaction;
- a run created before the rebind, whose wait opens after it, sends its later `send_message` to the
  bound IGSID;
- two consecutive `collect_input` steps: the second prompts at once (no quiet period), and a
  correction sent after it is accepted into the second wait as the stated premise;
- a fast reply racing the rebind (barrier between the DM insert and the re-route scan) is matched,
  not stranded; a replay with one valid DM sends no retry prompt;
- DM sent before the promoted wait's prompt attempt started is not credited to it; a DM sent after
  it started is (the stated premise);
- a `prompt` job going `dead` closes the wait `send_failed`, fails the run and promotes the next
  queued wait;
- a `permanent` prompt failure closes the wait, and a later DM from that user is `unmatched`;
- `already_done` on a prompt starts the timeout and the wait times out; a `dm`-kind wait times out
  from its send; a retry prompt neither restarts the timeout nor moves the cursor;
- cancelling A's open wait promotes B's queued wait, skipping cancelled runs;
- promoted wait times out from its own send; a promoted `dm` wait after more than 24 h becomes
  `expired` and a non-first-prompt expiry does not time out at once;
- backlog delays the prompt: timeout counts from send, not from `opened_at`; `prompt_send_lag` fires
  on an unsent prompt older than 1 h;
- private-reply wait promoted after 7 days becomes `expired`; queue overflow records `queue_full`;
- an `unmatched` row survives the 30-day sweep, is redacted at 90 days, and a row re-routed to
  `answered` follows the 30-day rule (retention suite, ADR-0001);
- duplicate DM webhook (same `mid`) resumes the run once; an edit event changes nothing.

## Pros and Cons of the Options

- K1: Good, key known before any send. Bad, unreachable if IDs differ, and nothing recovers it.
- K2 + aliases: Good, uses the documented IGSID and still has a key before the send. Bad, a rebind
  step, a table and a re-route job; the crash window above.
- K3: Good, no dependence on `from.id`. Bad, no clash check before the bind, which is when
  viral-post clashes happen.
- Supersede: Good, simplest, newer prompt goes out at once and matches its public reply. Bad, ends
  the older lead and misattributes a scrolled-up answer.
- Queue: Good, mostly unambiguous answers, leads survive by the rules above. Bad, delay and extra
  states.
- Reject: Good, unambiguous, no new states. Bad, the second automation never gets its answer.
- Fan-out: Good, nothing waits. Bad, one DM ("me@x.com") satisfies unrelated questions.
- Content routing: Good, different questions could proceed in parallel. Bad, overlapping validators
  make routing nondeterministic and the user sees interleaved questions.

## More Information

- Design doc: docs/design/0001-backend-architecture.md, reference flow steps 4-7.
- Meta sources: webhook examples, private-replies, messaging-API and self-messaging docs on
  developers.facebook.com (IDs, private-reply rules, windows); the research on automation engines
  (Inngest drops early events, Camunda picks one waiter).
- Revisit if: the sandbox shows `from.id` differs from the IGSID or is unstable (rethink K2); Meta
  documents them as equal (rebind becomes an assertion); the sandbox shows private replies limited
  per user (reconsider Reject); product wants parallel questions (content routing) or conversations
  that must not be interleaved (let a run's next wait jump the queue, accepting the starvation cost).

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:01:52Z
- **Amendment** (sixth: disabled-only comments record no_match, migration wording aligned with ADR-0008, redaction/metrics/enqueue/per-account-pause text alignments): signed drmozg@2026-11-28T18:45:41Z

- **Cross-reference correction** (ADR-0001 dead-hook signature): written 2026-12-01T20:13:08Z by Codex (`gpt-6.1-terra`); trigger: user-approved governance reconciliation.
