# Comment-Triggered Automations

A TypeScript backend for turning social media comments into conversations. Fastify accepts webhooks, PostgreSQL stores events and workflow state, and a separate worker runs the jobs.

## Architecture at a glance

![Signed webhooks reach Fastify. PostgreSQL commits the inbox event and job before Fastify returns 200. The worker claims jobs and sends replies through the platform gateway.](docs/media/architecture/system-structure.png)

[Run lifecycle](docs/architecture-at-a-glance.md#run-lifecycle) · [Database model](docs/architecture-at-a-glance.md#database-model) · [Edge cases](docs/architecture-at-a-glance.md#edge-cases)

## Execution traces

**A `pricing` comment starts a DM conversation.** The run can wait for the buyer to reply and pick up where it left off.

![A public reply directs the buyer to a private email prompt. A valid reply resumes the run and sends the link.](docs/media/architecture/02-comment-to-dm.gif)

**A webhook arrives twice.** Recording the event and queuing its job share one transaction, so a replay creates no extra work.

![The first delivery writes the inbox event and job. The second delivery returns 200 without queuing another job.](docs/media/architecture/01-process-topology.gif)

**Two runs wait for the same buyer.** A reply can close only the open wait. The next prompt is delayed to give late follow-ups time to arrive.

![Run A takes the reply before its timeout can close the wait. Run B then opens its wait and schedules its prompt.](docs/media/architecture/03-reply-correlation.gif)

**A DM lands just before the API call times out.** A matching outbound webhook confirms delivery before the worker tries another send.

![The worker records its send attempt, sees the timeout, and uses the matching outbound webhook to mark the DM delivered.](docs/media/architecture/04-send-reliability.gif)

[Architecture](docs/design/0001-backend-architecture.md) · [Decision records](docs/decisions/) · [Ingest tests](src/ingest/plugin.test.ts) · [Wait tests](src/waits/closer.test.ts) · [Send recovery tests](src/engine/reconcile.test.ts)

## Skills and AI use

I set the direction, chose the tradeoffs, and reviewed and approved the design and its amendments. Claude and Codex drafted the design, implemented the backend and tests, reviewed the changes, and made the diagrams under my direction.

| Skill or tool | What improved |
| --- | --- |
| `mz-research-pipe:deep-research` | Surfaced duplicate and out-of-order webhook delivery and ambiguous send outcomes early enough to design for them. |
| `mz-gov:govern` and its review panels | Turned decisions about reply races and send retries into reviewable ADRs. The audits checked 480 claims and caught an alert that could never fire. |
| `mz-orchestrate:orchestrate` with Claude and Codex | Review and repair cycles caught a worker shutdown race. The revised protocol charges a job attempt at activation, so a claim abandoned before activation does not spend one. |
| `animation:anim-shot`, `animation:anim-render`, and FFmpeg | Turned the cases into diagrams with distinct states and at least five seconds to read each one. FFmpeg kept all four GIFs under 1 MB combined. |

## Current scope

The demo runs with a fake platform adapter. Live Instagram sends, management endpoints, operator scripts, load tests, scheduled maintenance, subscription checks, and sampled production metrics are still pending.

<details>
<summary>Database upgrade notes</summary>

The approved [job reservation and activation amendment](docs/rfcs/0001-job-reservation-activation.md) is recorded in ADR-0001; the cancellation sequence fence is recorded in ADR-0003 and ADR-0008. Stop and drain all old workers before migrating and starting new ones; activation commits cannot atomically prove handler execution. Before migrating a pre-0004 database, stop old run creators and cancellation producers and resolve all queued, running and dead legacy `cancel_runs` jobs. The migrations run in one transaction: if 0005 rejects pending intents, 0004 and its new intent table roll back too. If 0004 is already applied, resolve its cancellation jobs and intents before 0005. Recovery depends on the deployed version and outstanding requests: prepare and rehearse a version-specific operator procedure before deployment. Do not bypass the guard by deleting intents or inventing historical ordering.

</details>

<details>
<summary>Assignment brief</summary>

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

</details>
