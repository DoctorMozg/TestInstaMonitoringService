# Comment-Triggered Automations

A TypeScript backend for turning social media comments into conversations. Fastify accepts webhooks, PostgreSQL stores events and workflow state, and a separate worker runs the jobs.

## Architecture at a glance

| System structure | Run lifecycle |
| --- | --- |
| [![Fastify commits each webhook event and job to PostgreSQL before acknowledging it. The worker claims jobs and sends replies.](docs/media/architecture/system-structure.png)](docs/media/architecture/system-structure.png) | [![A versioned run replies publicly, waits for an email, and sends a link after a valid reply.](docs/media/architecture/execution-design.png)](docs/media/architecture/execution-design.png) |

| Database model | Edge cases |
| --- | --- |
| [![Automation versions link to runs, waits, and send attempts. Inbox events queue jobs, and echoes can confirm sends.](docs/media/architecture/database-model.png)](docs/media/architecture/database-model.png) | [![How the service handles duplicate webhooks, reply and timeout races, worker shutdown, and uncertain sends.](docs/media/architecture/edge-cases.png)](docs/media/architecture/edge-cases.png) |

[Architecture gallery and design references](docs/architecture-at-a-glance.md)

## Run locally

You’ll need Node 24.22.3 or later, pnpm 10.10.0, and Docker. From the repository root:

```sh
pnpm install --frozen-lockfile
docker run -d --rm --name insta-postgres -p 127.0.0.1:55432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:17.6-alpine
until docker exec insta-postgres pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done

export DATABASE_URL=postgresql://postgres:postgres@127.0.0.1:55432/postgres
export PLATFORM_ADAPTER=fake META_APP_SECRET=local-app-secret
export META_VERIFY_TOKEN=local-verify-token GATEWAY_TOKEN_SECRET=local-gateway-secret
pnpm db:migrate
pnpm dev
```

From another terminal, check readiness with `curl -fsS http://localhost:3000/readyz`. To clean up, stop the app and run `docker stop insta-postgres`.

## Test

The end-to-end test starts its own PostgreSQL container, API, and worker and exercises the full `pricing` comment-to-DM flow.

```sh
pnpm test tests/e2e/reference-flow.test.ts
pnpm test  # Full test suite
```

[Architecture design](docs/design/0001-backend-architecture.md) · [Decision records](docs/decisions/)

## Skills and AI use

I set the direction, chose the tradeoffs, and reviewed and approved the design and its amendments. Claude and Codex drafted the design, implemented the backend and tests, reviewed the changes, and made the diagrams under my direction.

| Skill or tool | What improved |
| --- | --- |
| `mz-research-pipe:deep-research` | Surfaced duplicate and out-of-order webhook delivery and ambiguous send outcomes early enough to design for them. |
| `mz-gov:govern` and its review panels | Turned decisions about reply races and send retries into reviewable ADRs. The audits checked 480 claims and caught an alert that could never fire. |
| `mz-orchestrate:orchestrate` with Claude and Codex | Review and repair cycles caught a worker shutdown race. The revised protocol charges a job attempt at activation, so a claim abandoned before activation does not spend one. |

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
