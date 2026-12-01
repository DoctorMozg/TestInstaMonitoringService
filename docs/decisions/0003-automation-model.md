---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Automation definition model: versioned linear steps with typed registries

<!-- mz-gov:agdr start -->
agdr_id: agdr-0003
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:04:03Z
<!-- mz-gov:agdr end -->

## Links
- Part of: [Backend architecture](../design/0001-backend-architecture.md)
- Depends on: ADR-0001 (jobs, `cancel_runs`, `execute_step` key), ADR-0002 (waits, `cancelled` state, identity rebind), ADR-0004
  (management API), ADR-0005 (send channels and policies), ADR-0006 (Zod 4, `erasableSyntaxOnly`)

## Context and Problem Statement
Customers define automations that start on a comment. The brief's example is linear: match "pricing" → reply to the comment → DM asking
for an email → wait → DM a link. The brief leaves the level of generality to us and grades the justification. ManyChat-style tools
range from fixed templates to visual flow graphs (research §1). The definition is persisted, and in-flight runs (paused up to 72 h,
longer when queued) must keep working while customers edit. How general should the model be, how are edits versioned, which automation
runs when several match one comment, and how is a run deduplicated?

## Decision Drivers
- Extensibility: new trigger types, step types, validators and platforms without an engine rewrite or a change to the run tables.
- Correctness under edits and races: an edit must not silently change a waiting run, one comment must not start two DM conversations,
  and a duplicate or rebound identity must not defeat dedupe.
- Legibility: the model can be explained with one example and one state machine.
- Build and test cost: size of the execution model, validation surface and test matrix.
- Fit to the brief: how directly the model expresses the flows the brief describes.
- Platform rule (premise, see Premises): one private reply per comment; further DMs only after the user answers (research: IG identity
  §2).

## Considered Options
1. Fixed templates (do-minimum baseline): a few hard-coded flows ("keyword → collect email → send link") with parameters (keywords,
   texts, link).
2. Versioned linear list of typed steps, with registries for trigger, step and validator types.
3. State machine, Step Functions style: `StartAt`, `States`, each state with `Next`, plus a `choice` state for branching.
4. Graph flow builder: nodes and edges with conditions, branches, loops and merges (n8n / ManyChat Flow Builder style).
5. Event-condition-action rules without run state. Listed for completeness; "wait for the reply, then send the link" is inherently
   stateful, so it does not fit the brief.

Excluded: code-as-definition (Temporal, Inngest workflows). Customers, not engineers, author automations, so a definition must be data.

| Option | Extensibility | Edits and races | Legibility | Build and test cost | Fit to brief |
|---|---|---|---|---|---|
| 1 Fixed templates | new flow = code change | trivial to pin | highest | lowest | exact for one flow only |
| 2 Linear list | new step type = registry entry + A5 policy row | one cursor, pinned | one example | small | exact, plus near variants |
| 3 State machine | as 2, branching included | one cursor, pinned | needs a diagram | medium: reachability and cycle checks, bigger test matrix | exact; branching unused |
| 4 Graph builder | highest | active-node set, merges, which waits are live | hardest | highest | far beyond |
| 5 ECA rules | rules only | state invented implicitly | simple until a wait appears | low, then grows | cannot express the wait |

Sub-decisions (each with its own options below): versioning, matching several automations, run dedupe scope, disable semantics.

## Decision Outcome
Chosen option: "Versioned linear list of typed steps with registries" (2). It expresses the brief's flow and its realistic neighbors
(ask for a phone number, send a second link) as data, keeps the run to a cursor over a list, and can gain branching (option 3 or structured branch blocks) without
migrating v1 rows. Option 3 is the real runner-up. We defer it because every flow in the brief is linear, branching has no stated requirement,
and a linear list is the special case of a state machine where each step's implicit `next` is the following step. `schemaVersion: 2`
can add branching while v1 rows keep parsing. The form is open: structured `branch` blocks, or `next` and `choice`. The v2 ADR picks
one; this ADR does not.

Definition shape (JSON in `automation_versions.definition`, Zod-validated at publish):

```ts
{
  schemaVersion: 1,
  trigger: { type: "comment.keyword", posts: "all", keywords: ["pricing"], match: "word" },
  steps: [
    { id: "ack",  type: "reply_comment", text: "Sent you a DM!" },
    { id: "ask",  type: "collect_input", prompt: "What's your email?", validator: "email",
      saveAs: "email", retryMessage: "That doesn't look like an email, try again?",
      maxRetries: 2, timeout: "24h", onInvalidExhausted: "end", onTimeout: "end" },
    { id: "link", type: "send_message", text: "Here you go: https://… ({{email}})" },
  ],
}
```

`posts` is `"all"` or a list of post ids. `onTimeout` and `onInvalidExhausted` can only be `end` in v1: there are no goto targets, and
after a timeout the 24h window is usually closed, so nothing could be sent anyway. `collect_input.timeout` has a maximum of 72 h: a
wait holds the user's only open slot (ADR-0002), so an unbounded timeout would block every later automation for that user. The 72 h cap
bounds private-reply prompts; a queued `dm` prompt is bounded by its 24 h guard. The reference flow is `reply_comment → collect_input → send_message`, an accepted case of the publish walk below.

### Registries
- Registries are plain maps from a string type to an entry; no enums or decorators (`erasableSyntaxOnly`). The step registry is split
  by module (ADR-0004 import rules):
  - `automations/` holds the definition side, `{ schema: ZodType, sends: 'public_reply' | 'dm' | 'none' }` per step type, used by publish
    validation and re-parse on load.
  - `engine/` holds the executor side, `{ execute(ctx) }`, keyed by the same type names.
  - A key-set check asserts both registries have identical keys, so a type cannot be publishable without an executor or the reverse. It
    runs at worker startup and in CI, because only the worker imports `engine/`; the api cannot (ADR-0004), so the api relies on the
    deploy order below.
  - Trigger and validator registries live in `automations/` (schemas, matching, key functions); any runtime parts sit in `routing/` or `engine/`.
- v1 step types: `reply_comment` sends `public_reply`; `send_message` and the prompt of `collect_input` send `dm`. This is the one
  canonical list, and ADR-0005's send-policy table is keyed to it. Tag and webhook steps are not in v1: they would send `none` and
  need an outbound port, an attempt rule and an egress policy in ADR-0005 first, so they arrive with their own ADR.
- The engine, not the step, decides the channel: the first DM-sending step of a run goes out as the private reply to the trigger
  comment, later ones as in-window DMs. That mapping is ADR-0005's.
- A trigger entry is `{ schema, match(event, def), triggerKey(event), onceKey?(event, automationId) }`.
- Cost of a new step type: one schema entry, one executor entry, plus a send-policy row, an error mapping and a window guard in
  ADR-0005 when it sends. The definition column and the run tables do not change.

### Publish validation (two passes)
1. Zod shape: known types, unique step ids, required fields.
2. Semantic pass: every `{{var}}` is defined by the `saveAs` of an earlier step; no unreachable steps (relevant once branching exists,
   checked from day one); and a messaging-state walk over the steps:
   - States: `no_dm` → (any DM-sending step, which goes out as the private reply) → `awaiting_reply` → (the answer to a
     `collect_input`) → `in_window`.
   - A DM-sending step is allowed only in `no_dm` or `in_window`. In `awaiting_reply` it is rejected: Meta allows no second message
     before the user answers, so every lead would end in `window_closed`. The private reply must therefore be a `collect_input` prompt
     if any later DM is to be sent.

The walk checks platform message order, not queueing behind another automation's wait. Publish also warns about overlaps (see Matching). A rejected definition returns the failing pass and step id.

### Versioning and compatibility
- Publishing creates an immutable `automation_versions` row; `automations.current_version_id` points at it; new runs use it; runs keep
  `runs.automation_version_id` to the end.
- Schemas are append-only per `schemaVersion`: a step may gain optional fields, never change meaning. A new optional field's default
  must reproduce the old behaviour, and publish stores the definition with defaults applied, so a default changed in code later does
  not change pinned runs. A change of meaning needs a new type name or a `schemaVersion` bump with the old interpreter kept.
  Validator behaviour is code and reaches live runs on deploy, so a change of meaning ships under a new validator name.
- Pinned definitions are re-parsed on load with strict object schemas (`z.strictObject`; every object in the definition schema is strict), so a field an old worker does not know fails
  the parse instead of being stripped. A failed re-parse is a deploy race, not bad data: the job is released with `reschedule(+5 min)`
  and an alert, under the 24 h cap on unknown versions (ADR-0001), and the run is not failed. Deploy order is worker before api, so a
  step type or field is executable before it is publishable. Rollback is the reverse, api first, then worker.
- Routing parses every enabled automation of the account. If one definition fails the strict re-parse, the whole `process_inbox` job is
  rescheduled (+5 min, alert) under the same 24 h cap; that automation is not skipped, because skipping would silently change which
  automation matches. Past the cap the job goes `dead` with an alert; the dead job (`listDead`) is the record of the
  dropped comment, and its `inbox_events.routing_outcome` stays unset.
- A fixture test parses every committed v1 definition against the current registry on each build and compares the parsed output with
  a stored snapshot, so a changed default is caught.
- Persisted micro-formats are part of the contract: step type names, `{{var}}` syntax (a literal `{{` is written `\{{`), durations like
  `"24h"` (`collect_input.timeout` at most `"72h"`), validator names, `onTimeout` values, and default values. They change only through
  `schemaVersion`.
- The definition is also the management API request body (ADR-0004), so a bump is an API versioning event.
- v1 exit: when v2 ships, v1 rows are upcast on read by a pure function, so the engine keeps one interpreter, not two. Versions are
  immutable and never rewritten, so the upcaster lives as long as any run or `current_version_id` points at a v1 row. Runs end by
  themselves; `current_version_id` is the half that can last forever, and ends only when each customer republishes (or an operator
  script republishes for them).
- A later `goto` must use `runs.cursor_seq` in job and attempt keys (ADR-0001 `step:<run_id>:<cursor_seq>`, ADR-0005 attempt rows) so a
  revisited step id gets a new key; loops also need a per-run step budget.

### Matching
- Keywords are stored raw. At match time both the comment and each keyword are normalized with NFKC and lower-cased, and the keyword
  matches as a whole word with Unicode-aware boundaries: `(?<![\p{L}\p{M}\p{N}])kw(?![\p{L}\p{M}\p{N}])` with the `u` flag, keyword
  regex-escaped. `\p{M}` keeps a combining vowel sign (Devanagari matras) from counting as a boundary. JS `\b` is ASCII-only even with
  `u`, so it would never fire on Cyrillic. Accents are not stripped and Turkish dotted-I is not folded to `i`: accepted. A keyword
  containing a character from a script written without spaces (Han, Hiragana, Katakana, Thai, Lao, Khmer, Myanmar) falls back to
  substring match.
- `Intl.Segmenter` is the alternative: it segments unspaced scripts properly, but depends on full-ICU in the Node build (UNVERIFIED,
  checked by a test on the CI Node binary), and a word segmenter splits differently from what a customer typed. Lookarounds avoid
  that dependency; the price is substring matching for unspaced scripts, which we accept in v1. Accent-insensitive matching is a
  later optional trigger field (default off), within v1's append-only rules.
- Because normalization runs at match time, a rule change never rewrites stored versions; it changes matching for live automations only
  through a deploy, which the keyword tests pin.
- When several enabled automations match one comment: the most specific scope wins (post-scoped over all-posts), then higher
  `priority`, then oldest `created_at`, then lowest `id`. `automations.created_at` is written from the Clock (no `DEFAULT now()`) and
  is a logic column here. The losers are not run.
- Fall-through is not done: if the winner is blocked by its `once_key`, the comment ends with outcome `deduped`; the next automation
  does not take over. Upside of fall-through: a user who finished the first offer could still reach a second one. It loses because the
  second automation answering the same user on the same comment looks like spam, and which flow a user gets would depend on that user's
  history, which no customer can predict.
- Publish compares the new definition with the account's other enabled automations and shows an overlap warning (same keyword,
  overlapping scope, both containing a `dm` step). It does not reject: overlaps are often intended (a post-scoped override of an all-
  posts default).
- Per-comment routing outcome is stored on `inbox_events.routing_outcome`, one `CHECK` list for both paths. Comments: `started`,
  `no_match`, `deduped`, `shadowed`, `disabled`, `account_inactive` (the account is `reauth_required`, `paused_abuse` or `offboarded`; run creation skips it) (`started` is the old
  `matched`; `disabled` and `account_inactive` are new). Inbound DMs, written by ADR-0002:
  `answered`, `invalid`, `unmatched`. `no_match` is a comment no automation matched; `unmatched` is a DM with no open wait, and only
  `unmatched` is retained past the 30-day sweep (ADR-0001 retention, ADR-0007), so comment explanations expire after 30 days: accepted.
  The runs view (ADR-0004) reads the column, so a customer can see why a comment did not start a flow. A `runs` row is created only for
  `started`.
- `routing/` also writes `runs.trigger_comment_at`, the IG Comment `timestamp` normalized to `timestamptz`, NOT NULL, which later guards (the 7-day private-reply
  window, ADR-0005) read.

### Run dedupe
Both keys are computed by the trigger registry and stored on `runs`:

- `trigger_key` NOT NULL UNIQUE, `ig:comment:<comment_id>`: one run per comment. It absorbs Meta redeliveries and the duplicate comment
  webhooks ad posts can produce. A redelivered trigger hits `ON CONFLICT DO NOTHING` on the run insert (ADR-0001 names `trigger_key`)
  and is recorded `deduped`, so the runs view cannot tell a redelivery from "this user already went through the flow". The platform
  prefix keeps a second platform's ids from colliding. Ingest dedupe on `(platform, external_id)` stays the first line of defence.
- `once_key` UNIQUE, `<automation_id>:ig:<post_id>:<trigger_author_id>`: product policy "first comment per user per post" (as in
  ManyChat). A user who comments twice on one post would otherwise get two DM conversations, which reads as spam and burns the
  private-reply budget. Ended runs count: one that timed out, failed validation or was cancelled still holds the key. Nullable only for
  triggers that declare no once rule; Postgres UNIQUE ignores NULLs, which is intended there. A `once_key` conflict is also recorded
  `deduped`.
- `trigger_author_id` is the comment webhook `from.id`, written once and never updated. The messaging id (`runs.contact_igsid`) can be
  rebound by ADR-0002 to the private-reply `recipient_id`, so it is not a stable key. Whether `from.id` equals that id is UNVERIFIED
  (ADR-0002); the key needs only that `from.id` is the same value on every comment by the same user.
- A new comment-shaped trigger type supplies its own key functions, with no migration. A non-comment trigger also needs one
  expand migration that relaxes the NOT NULL trigger columns on `runs`, and a new platform supplies a prefix plus one expand
  migration on `accounts` (ADR-0008 rows 2, 4).
- The shape of `once_key` is a pre-launch gate: tightening it later needs a backfill of every run row. ADR-0005's sandbox check
  (below) must settle the private-reply cap before launch; the fallback is to enforce the stricter rule in `routing/` without
  changing the column.

| Dedupe scope | Effect | Verdict |
|---|---|---|
| Per post per user (chosen) | one conversation per user per post; a second post starts a new one | matches ManyChat, bounds spam |
| Per contact, ever | one conversation per user per automation; strongest spam bound, one capture per person across posts | blocks legitimate leads from later posts |
| While active only (key freed when the run ends) | user can re-trigger after finishing | repeat comments re-send the offer and burn the private-reply budget |

### Disabling
- Mode "stop new runs" (default): matching skips the automation, because routing loads only enabled automations (ADR-0008 row 7),
  so a comment that only it would match is recorded `no_match`; `disabled` is recorded when the winner is found disabled at its
  `FOR SHARE` read, a disable that committed after the load. Runs already started, including ones with queued
  waits, finish on their pinned version.
- Mode "stop and cancel in-flight": additionally enqueues `cancel_runs` (ADR-0001 key `cancel:<automation_version_id>:<request_id>`,
  one per version with live runs). Every wait ends through the one closer in `waits/` (ADR-0002), and `cancel_runs` uses it:
  - It works one user key per transaction: take that user's lock, cancel that key's `open` and `queued` waits of runs on this version
    and those runs, then promote the next live wait of that user. It never holds two user locks, so it cannot deadlock with the identity rebind's sorted
    pair (ADR-0002).
  - It is cursorless. A durable cancellation intent captures `cutoff_seq`, the greatest existing run `creation_seq` for that version (or zero), under the automation row lock. Run creation takes the shared lock before sequence allocation; intent creation takes the exclusive lock. `requested_at` is metadata, not the ordering fence. Each pass selects up to 100 active covered runs with `creation_seq <= cutoff_seq`, so runs started after re-enable are untouched even when timestamps tie. If more remain, it continues with `reschedule(trx, token, now)` on the same row and key; a pass that cancels nothing while covered live runs remain calls `fail` so the job can reach `dead` (ADR-0008 row 7).
  - Intent and job are enqueued atomically. The intent remains through queued, running and dead job states until successful settlement. Promotion and send preparation serialized after a covering intent are blocked. A send prepared before the intent commits can still reach the platform afterward; a database fence cannot recall it. Jobs of cancelled runs are no-ops and promotion skips their waits.
  - Cancelled runs keep their `once_key`: cancelling is final for those users on that post, and the disable dialog says so.
    There is no release action in v1. Releasing the key would silently re-ask those users after a re-enable, so re-asking should be a
    deliberate act; an operator can release keys with one `UPDATE`, which is recorded.
- `automations.disabled_mode` records the mode, null while enabled. Run creation reads the automation row `FOR SHARE` in the run-
  creation transaction and disable's `UPDATE` takes the row lock, so a concurrent disable is never missed. Versions are listed after the `UPDATE`, in the same
  transaction.

### Premises
- One private reply per comment is UNVERIFIED (research §2 leaves open "per comment vs per user per media"). We design for per comment
  and treat error 100/2534025 as permanent. ADR-0005's sandbox check settles it. Under the stricter reading, the first DM would be
  capped per user and media, and `once_key` would drop `automation_id`.
- Ad-post duplicate webhooks sharing one comment id and post id is assumed (verify: replay a captured ad-post payload through ingest).

### Schema deltas this ADR adds
- `runs`: `automation_id`, `trigger_key`, `once_key`, `trigger_author_id`, `trigger_comment_at` (NOT NULL), `cursor_seq`; status gains `cancelled`.
- `automations`: `priority`, `created_at` (Clock-written, no `DEFAULT now()`), `disabled_mode`.
- `inbox_events`: `routing_outcome` with the single `CHECK` list above.

### Consequences
Reversibility: one-way-ish for v1 field semantics (rows are persisted and pinned, the format is part of the API); cheap in the
direction of more generality (upcast to `schemaVersion: 2`).

- Good, because the brief's flow and its variants are configuration, not code.
- Good, because edits cannot change a waiting run, and a customer edit and a deploy are both covered (strict re-parse that reschedules,
  append-only schemas, defaults stored at publish).
- Good, because the run is a cursor over a list, so one state machine for runs and one for waits.
- Good, because flows that break platform message order and undefined variables are rejected at publish, not per lead.
- Bad, because flows that branch on the answer are not expressible until v2.
- Bad, because every published `schemaVersion` needs an upcaster for as long as a run or `current_version_id` points at it, and the
  micro-formats are frozen.
- Bad, because a published version cannot be corrected for runs already started; the only remedy is cancellation, and a DM already sent
  cannot be unsent.
- Bad, because a lower-priority or all-posts automation with the same keyword does not fire on a comment won by another; visibility
  (`routing_outcome`) and the publish warning are the mitigation.
- Bad, because "once per user per post" also blocks a user whose run timed out or was cancelled.
- Bad, because a worker rolled back below the api's version leaves runs of newer definitions rescheduling until the 24 h cap, and every definition published after the deploy fails strict parse on
  the older worker; past the cap the job goes `dead`, `onDead` ends the run and it keeps its `once_key`. Roll back api before worker and
  keep a worker rollback under 24 h.

### Affected components
- `automations/`: definition-side registries (`schema`, `sends`), publish validator, keyword matcher, disable modes.
- `routing/`: winner selection, `trigger_key`, `once_key` and `trigger_comment_at` writes, `routing_outcome` for comments.
- `engine/`: executor registry (key set checked against `automations/` at worker startup and in CI), cursor and `cursor_seq`, strict
  re-parse on load with reschedule, cancelled-run no-ops; ADR-0001: `cancel_runs` job kind, which continues through `reschedule` on its own row and key (no second enqueue under the unique dedupe key), and the
  `execute_step` key.
- ADR-0002: `waits/` closer used by `cancel_runs`, promotion rule, `cancelled` producer, DM-path `routing_outcome` values, retention of
  `unmatched`.
- ADR-0001 retention and ADR-0007 row 5: `unmatched` exemption keyed to the `CHECK` list.
- ADR-0005: send-policy rows keyed to this step-type list, channel mapping, the private-reply sandbox check.
- ADR-0004 management API: definition as request body, overlap warning, disable modes and dialog text, runs view; deploy runbook: worker
  before api, rollback api before worker.
- Design doc data model: the schema deltas above, and the test suite (v1 fixture and snapshot, keyword and dedupe cases).

### Confirmation
- Publish rejects unknown step types, duplicate ids, missing fields, and `collect_input.timeout` above 72 h (Zod pass).
- Publish accepts `reply_comment → collect_input → send_message` (the reference flow) and `collect_input → send_message →
  send_message`; it rejects `send_message → collect_input` and `reply_comment → send_message → send_message`, and a `{{email}}`
  reference with no earlier `saveAs: "email"` (semantic pass).
- Fixture test: every committed v1 definition parses against the current registry and matches its stored snapshot.
- Old-registry worker meets a definition with a new step type or field: the job is rescheduled (+5 min) with an alert and the run is
  not failed. The key-set check fails worker startup and CI when the registries diverge.
- Edit while a run waits: the run resumes and finishes with the old version's texts.
- Disable with cancel: user U has an open wait on automation A and a queued wait on B. After cancelling A, B's wait is promoted and its
  prompt sent; A's run is `cancelled` and no further DM goes out for it. A cancel over 250 live runs cancels all 250, across three claims of one job.
- Concurrent disable and route on one automation: either the run is created before the disable commits and is then cancelled, or
  routing records `disabled`; no run starts after disable.
- A comment that only an automation disabled before it arrived would match is recorded `no_match`.
- Two automations match "pricing": the post-scoped one runs; with equal scope the higher priority runs; the rest are recorded
  `shadowed`, and the runs view shows it.
- The winner is blocked by `once_key`: outcome `deduped`, no run, no fall-through to the second match.
- Rebind `contact_igsid` to a `recipient_id` different from `from.id`, then a second comment from the same `from.id` on the same post:
  no run, no constraint error.
- Duplicate comment webhook with the same comment id: one run, second recorded `deduped`.
- Keyword tests: case, accents, emoji, punctuation ("Pricing!", "PRICING", "pricing?"); Cyrillic whole word; no match inside a longer
  word ("pricings"); a Devanagari keyword followed by a combining vowel sign does not match as a whole word; a Han keyword matched as a
  substring.

## Pros and Cons of the Options
### Fixed templates (baseline)
- Good, because it is the least code and trivially explainable.
- Bad, because each new flow shape is an engineering change; it fails the extensibility driver.

### Versioned linear typed steps with registries (chosen)
- Good, because it maps directly to the brief's example and keeps the state to a cursor.
- Good, because a linear list is a strict subset of either branching form, so the move is additive.
- Good, because UI presets over the linear engine give the baseline's simplicity without its cap, so option 1 can be the first UI layer.
- Bad, because each step type needs a Zod schema and an executor (plus a send policy when it sends).
- Bad, because every published `schemaVersion` keeps an upcaster, and a future visual editor must round trip the format.
- Bad, because there is no branching until `schemaVersion: 2`.

### State machine (`StartAt` / `Next` / `choice`)
- Good, because it keeps a single cursor and gives branching on day one; step ids already exist.
- Bad, because publish needs graph validation (reachability, cycles, dangling `Next`), and the test matrix grows with every branch.
- Bad, because the brief has no branching requirement; the cost would be paid for nothing now.

### Graph flow builder and event-condition-action rules

- Graph: good, because it matches mature products and covers branches and loops. Bad, because edge selection, merge points and "which
  waits are active" multiply the execution model, and the run stops being a cursor, which makes recovery harder to test.
- ECA: good, because each event is independent. Bad, because the wait for the user's reply is stateful; the state would be reinvented
  implicitly.

### Matching several automations
| Option | Predictable | Customer surprise | Publish friction | One DM conversation per comment | Explainable |
|---|---|---|---|---|---|
| First match by `priority` | yes | a specific automation can lose to a general one | none | yes | one rule |
| Most specific scope, then `priority`, then oldest, then `id` (chosen) | yes | low: a post-scoped override works as written | none (warning only) | yes | two rules |
| Reject overlaps at publish | yes | none | high: blocks intended overrides; order-dependent (whichever automation is published second is blocked) | yes | simple |
| Fan-out to all matches | yes | customers see every automation fire | none | no: a second DM-first automation fails at send | needs a conflict rule anyway |

- Fan-out has a real upside: automations that do not send the private reply (public reply only) never conflict, so nothing is
  silently shadowed. Only automations containing a `dm` step collide, but those still need a winner rule, so fan-out would add a rule
  instead of replacing one. We accept visible shadowing instead.
- Reject-at-publish is rejected because overlap is a normal setup (a default plus a per-post override), and the publish warning plus
  `routing_outcome` give the visibility without the friction.

### Versioning
- Immutable versions, runs pinned (chosen): edits cannot change a waiting run, and a version row is the unit that cancel-by-version
  (`cancel_runs`) addresses. Cost: a wrong link keeps going out until the run ends; the cancel mode is the remedy.
- Latest version on resume: a fixed link reaches waiting runs immediately. Rejected because a run waiting on "What's your email?" could
  resume into a flow that never asked it; the cancel mode now covers the urgent-fix case without this risk.
- Snapshot the definition onto each run: equivalent pinning with no versions table and no shared row to keep alive. Rejected because it
  copies the definition into every run row and leaves no handle for cancelling or auditing by version.

## More Information
- Related ADRs: ADR-0001 (runs, `step_executions`, jobs and key shapes), ADR-0002 (`collect_input` waits, queueing, `cancelled`),
  ADR-0004 (management API), ADR-0005 (channel mapping, send policies, private-reply check), ADR-0006 (Zod 4, erasable syntax),
  ADR-0007 (retention).
- Design doc: backend architecture, data model, module `automations/`.
- Research: automation backend report §1 (template vs graph engines, versioning practice); Instagram identity research §2
  (private-reply limit, ad-post duplicate webhooks); stack facts (JS `\b` is ASCII-only; `Intl.Segmenter` and full-ICU status).
- The research's `UNIQUE(comment_id, automation_id)` is implied by `trigger_key` under one-automation-per-comment and is weaker, so it
  is not added.
- Revisit if: customers need branching on answers (`schemaVersion: 2`); the sandbox shows the private-reply cap is per user and media;
  customers ask for per-comment fan-out or for tag and webhook steps.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:04:03Z
- **Amendment** (sixth: disabled-only comments record no_match, migration wording aligned with ADR-0008, redaction/metrics/enqueue/per-account-pause text alignments): signed drmozg@2026-11-28T18:45:41Z
- **Amendment** (seventh: this service is Meta's webhook receiver, account-less dead jobs by operator script permanently, offboarded send_state with POST /account/offboard): signed drmozg@2026-11-28T19:31:53Z

- **Amendment** (durable cancellation intent and sequence fence): user approval 2026-12-01; written 2026-12-01T19:57:23Z by Codex (`gpt-6.1-terra`); trigger: user-approved governance proposal.
