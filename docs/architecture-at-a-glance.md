# Architecture at a glance

[System structure](#system-structure) · [Run lifecycle](#run-lifecycle) · [Database model](#database-model) · [Edge cases](#edge-cases)

## System structure

![Fastify verifies webhooks and writes the inbox event and worker job in one PostgreSQL transaction before returning 200. A separate worker polls for jobs and sends replies through the platform gateway.](media/architecture/system-structure.png)

[Process topology](decisions/0004-process-topology.md)

## Run lifecycle

![A matching comment starts a run pinned to an automation version. After a public reply, the worker saves a wait and sends an email prompt. A valid reply closes the wait and queues the link DM.](media/architecture/execution-design.png)

[Automation model](decisions/0003-automation-model.md) · [Wait correlation](decisions/0002-wait-correlation.md)

## Database model

![An automation has many versions. Each run is pinned to a version and has waits and send attempts. An inbox event queues a job, and an outbound echo can be matched to a send attempt.](media/architecture/database-model.png)

[Initial schema](../migrations/0001_init.sql) · [Full data model](design/0001-backend-architecture.md#data-model)

## Edge cases

![A unique key deduplicates webhooks. Only one of a reply and a timeout closes a wait. An unactivated job lease spends no attempt. A matching echo confirms delivery after a send times out.](media/architecture/edge-cases.png)

[Wait race tests](../src/waits/closer.test.ts) · [Job reservation and activation](rfcs/0001-job-reservation-activation.md) · [Send recovery tests](../src/engine/reconcile.test.ts)
