# Comment-Triggered Automations

Backend design for automations that start when someone comments on a customer's social media post. Written in TypeScript.

## Architecture in motion

### 1. From webhook to worker

The Fastify API acknowledges the webhook after PostgreSQL commits the inbox event and its job together. A separate worker polls for jobs.

![A signed webhook flows through the Fastify API and PostgreSQL to the worker.](docs/media/architecture/01-process-topology.gif)

### 2. From comment to conversation

A `pricing` comment starts a versioned run. The run replies publicly, asks for an email in a DM, and resumes when it receives one.

![The pricing comment triggers a public reply, a private email prompt, and a final DM with the link.](docs/media/architecture/02-comment-to-dm.gif)

### 3. One open wait per contact

Automations on the same platform and account share one open wait per contact. When a reply or timeout closes it, the next eligible wait can open.

![Run B queues behind Run A. After a reply or timeout closes Run A's wait, Run B opens its wait and schedules its prompt.](docs/media/architecture/03-reply-correlation.gif)

### 4. Job leases and send recovery

Reserving a job leaves its attempt budget intact until activation. The worker records each send attempt before calling the gateway, and it can reconcile an ambiguous DM using a matching echo.

![A worker reserves and activates a job, records the send attempt, then writes the result under the lease or reconciles an ambiguous DM.](docs/media/architecture/04-send-reliability.gif)

[Read the backend architecture design.](docs/design/0001-backend-architecture.md)

## Brief

> Assignment brief with the company name removed.

We want to let customers create automations that begin when someone comments on one of their social media posts.

For example:

When someone comments "pricing" on any Instagram post:

1. Reply to the comment with "Sent you a DM!"
2. Send the user a DM asking for their email address.
3. Wait for the user to respond.
4. Once an email address is received, send them another DM containing a link.

Design the backend system that would support this automation.

You are free to decide how general or extensible the automation system should be, as long as you explain and justify your decisions.

This feature already exists in my product. I am not evaluating whether your solution matches my implementation; I am evaluating your reasoning and engineering decisions.

You can assume the system already supports receiving comments and messages, replying to comments, and sending messages to social media platforms.

Describe the architecture, data model, and execution model, as well as any important reliability or concurrency considerations.

In addition, include a short write-up describing which parts of your solution you developed yourself and where you used AI.

## AI use

I worked in Claude Code (Claude Opus 5.5) with my own `mz-*` plugin pipelines: `mz-research-pipe` for research and `mz-gov` (`govern`) for architecture decisions. Claude and Codex agents subsequently implemented and reviewed the TypeScript backend and tests under my direction.

### What the AI did

- **Research.** I set the topic. AI web-research agents (deep-research) produced `.mz/research/2026_11_28_research_automation_backend_strict_ts.md`.
- **Drafting.** AI wrote all eight ADRs in `docs/decisions/` and the design doc `docs/design/0001-backend-architecture.md`.
- **Implementation.** AI agents wrote the implementation and tests, investigated failures, and reviewed changes; I directed the work and made decisions when tradeoffs arose.
- **Review.** AI critic panels (alternatives, reversibility, blast radius, assumptions) reviewed each draft. Separate AI audits then checked the ADRs against each other and the design doc against the ADRs. The coverage audit checked 480 claims.

AI also produced, from my prompts, the original architecture proposal the decisions started from (`.mz/task/2026_11_28_govern_program/proposal.md`) and the initial `CLAUDE.md`. The only text I put in by hand is the brief, copied verbatim from the assignment.

### What I did

I didn't write the ADR text. What I contributed was judgment at the gates. I read the full text of every ADR and the design doc before signing off, and each one's provenance footer records my approval and its timestamp. Seven amendment rounds were shown to me as diffs, and I approved them. The first sign-off on ADR-0001 and ADR-0002 was rejected, because I had been asked to approve text I hadn't seen. I approved both once the full text was pasted.

At each decision point I chose between options. Examples:

- moving `migrate` to `app/migrate.ts`
- replacing a dead-count alert with a last-OK-age gauge
- storing undecodable webhook items and acking 2xx
- letting ADR-0005's "treated as delivered" rule win for dead sends
- stripping NUL bytes from every item
- an operator script for account-less dead jobs
- taking "guidance" instead of a fourth review round

### Where the AI was wrong

Review caught these:

- An alert rule ("more than 4 dead in 1 h") that could never fire.
- Amendment wording that read as if `subscription_check` jobs carried no account id.
- An edit to a signed ADR made before its approval gate. It was reverted.

The decision trail with timestamps is in the `## Decisions` and `## Lessons` sections of `.mz/task/2026_11_28_govern_*/state.md`.

## Designed, not built

- **Instagram adapter:** ADR-0008 row 11 and ADR-0005's error table specify the `ExistingIntegration` shim. Only the fake adapter runs; Instagram startup requires a credential and then fails naming the unbuilt `ExistingIntegration` adapter.
- **Operator scripts:** ADR-0008 row 16 and its seventh amendment specify `scripts/redecode.ts` for decode-fallback recovery and `scripts/retry-dead.ts` for account-less dead-job recovery; operators cannot run these scripts in v1.
- **Load tests:** ADR-0004's load and readiness checks and ADR-0008 row 16's 1,000-entry follow-on are not implemented. Design premises U18, U19 and U34 remain unmeasured and the webhook body limit keeps Fastify's 1 MiB default.
- **Management operations:** ADR-0008 row 13 and ADR-0005 specify runs, inbox, account, resume, offboard and dead-job routes. `GET /v1/runs`, `GET /v1/runs/:id`, `GET /v1/inbox-events`, `GET /v1/account`, `POST /v1/account/resume`, `POST /v1/account/offboard`, `GET /v1/dead-jobs` and `POST /v1/dead-jobs/:id/retry` are absent; account resume and offboarding require SQL.
- **Maintenance ticker and retention sweep:** ADR-0008 rows 12 and 17, ADR-0001 retention and ADR-0007 row 5 specify scheduled maintenance. Retention queries are tested but are not scheduled.
- **Metrics sampler and subscription check:** ADR-0008 rows 9, 17 and 20 and its metric map specify sampled database, queue, wait, pause and subscription gauges. The `db_up`, `db_ping_seconds`, `pg_pool_waiting`, `jobs_*`, `waits_prompt_unsent_1h`, `app_sends_paused`, `pr_backlog_drain_seconds`, `subscription_last_ok_timestamp_seconds` and `sampler_last_run_timestamp_seconds` gauges remain at initial values, so dependent `ops/` alerts are not meaningful; `subscription_check` and `retention_sweep` jobs complete without work.

The approved [job reservation and activation amendment](docs/rfcs/0001-job-reservation-activation.md) is recorded in ADR-0001; the cancellation sequence fence is recorded in ADR-0003 and ADR-0008. Stop and drain all old workers before migrating and starting new ones; activation commits cannot atomically prove handler execution. Before migrating a pre-0004 database, stop old run creators and cancellation producers and resolve all queued, running and dead legacy `cancel_runs` jobs. The migrations run in one transaction: if 0005 rejects pending intents, 0004 and its new intent table roll back too. If 0004 is already applied, resolve its cancellation jobs and intents before 0005. Recovery depends on the deployed version and outstanding requests: prepare and rehearse a version-specific operator procedure before deployment. Do not bypass the guard by deleting intents or inventing historical ordering.
