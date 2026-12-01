# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A take-home assignment for Blotato: design the backend for customer-defined automations that start when someone comments on one of the customer's social posts. The reference flow: a comment matches "pricing" → reply to the comment → DM asking for an email → wait for the user's reply → once a valid email arrives, DM a link. The full brief is saved verbatim in `README.md`; leave that section unchanged.

The reviewer grades **reasoning and engineering decisions**, not whether the design matches their production system. Every design choice needs a stated justification, especially how general or extensible the automation model is.

## Required deliverables (from the brief)

- Architecture, data model, and execution model.
- Reliability and concurrency considerations. The flow pauses on "wait for the user to respond", so long-lived run state, timeouts, duplicate or out-of-order webhooks, and correlating an incoming DM with the waiting run all matter.
- A short, honest write-up of which parts were written by the author and which used AI. Keep notes on this as you work so the write-up reflects what actually happened.

## Scope boundaries

The brief says these already exist: receiving comments and messages, replying to comments, and sending DMs. Model them as interfaces or adapters at the edge. Don't build real Instagram/Meta API clients.

## Stack

Design decisions are recorded in `docs/decisions/` (ADRs) and `docs/design/0001-backend-architecture.md`; read them before changing a choice.

Chosen from `.mz/research/2026_11_28_research_automation_backend_strict_ts.md`. That report also covers Meta webhook and messaging constraints (24h window, private-reply limits, no send idempotency); read it before changing a choice or designing a flow step.

- **Runtime:** Node 24.22.3+ (a security release; older 24.x patches are vulnerable). Run `.ts` files directly through Node's type stripping, with no build step in development.
- **Type checking:** TypeScript 7.0.2 (native compiler), used only for `tsc --noEmit`. Run `npm view typescript version` before pinning.
- **HTTP:** Fastify 5. The webhook route must keep the raw body (buffer content-type parser) so `X-Hub-Signature-256` can be verified.
- **Validation:** Zod 4, at system edges (webhooks, env, automation definitions).
- **Database:** Postgres through Kysely + `pg`. Runs, waits and one `jobs` table (outbox and timers together) are our own tables, claimed with `FOR UPDATE SKIP LOCKED`. pg-boss or Graphile Worker is a fallback, not a drop-in.
- **Metrics:** `prom-client`, pull-based `GET /metrics`, collected by a Prometheus-compatible scraper, with alerts delivered through Alertmanager.
- **Tests:** Vitest + Testcontainers Postgres. Time comes from an injected `Clock`, since fake timers don't control `AbortSignal.timeout`.
- **Logging:** Pino.
- **Lint and format:** Oxlint with type-aware rules (tsgolint), Prettier and knip, run as local pre-commit hooks.
- **Package manager:** pnpm.

## TypeScript 7 constraints

- TS 7 ships no JavaScript API, so tools that import `typescript` break: typescript-eslint (peer `<6.1.0`), ts-node, ts-jest and some codegen. Avoid them. If one is unavoidable, alias `"typescript": "npm:@typescript/typescript6@^6.0.2"` and install TS 7 as `"@typescript/native": "npm:typescript@^7.0.2"`.
- TS 7 turns `strict` on and defaults `types` to `[]`, so tsconfig must set `"types": ["node"]`. `baseUrl` and `moduleResolution: node10` are gone.
- Type stripping needs `erasableSyntaxOnly` (no enums, namespaces or constructor parameter properties), `verbatimModuleSyntax` (use `import type`) and `rewriteRelativeImportExtensions` (relative imports end in `.ts`).
- The full strict tsconfig, including `noUncheckedIndexedAccess` and `exactOptionalPropertyTypes`, is in the report's TypeScript section.

## Commands

- `pnpm install --frozen-lockfile`: install exactly what `pnpm-lock.yaml` pins.
- `pnpm typecheck` / `pnpm lint` / `pnpm knip`: run the individual type, lint and unused-code checks.
- `pnpm format` / `pnpm format:check`: write or check formatting.
- `pnpm check:libs`: type-check the dependency probe.
- `pnpm check:clock` / `pnpm check:imports`: enforce injected time and module boundaries.
- `pnpm check:fast`: oxlint plugin check, typecheck, lint, knip, format check, Clock script and import-direction script. The commit hook runs it; no Docker needed.
- `pnpm check:lint-config`: fail if `.oxlintrc.json` `plugins` drops `eslint` or `oxc`, or if `oxlint --print-config` shows no `oxc/` rules in effect (part of `check:fast`).
- `pnpm check`: `check:fast` plus `db:types:check`, the Vitest suites and the start checks. CI runs it; needs Docker.
- `pnpm test`: run every Vitest suite.
- `pnpm vitest run <file>`: run a single test file.
- `pnpm db:migrate`: one-shot pre-deploy migration step (`src/app/migrate.ts`).
- `pnpm db:types`: regenerate `src/db/types.ts` with kysely-codegen against a Testcontainers Postgres.
- `pnpm db:types:check`: regenerate and fail if `src/db/types.ts` changed.
- `pnpm start:api` / `pnpm start:worker`: start the API or the worker process.
- `pnpm dev`: start both entry points in one process for local development.
- `pnpm check:start`: start checks (process boots, `/healthz` answers 200, SIGTERM exits 0).

Cross-module imports use the `package.json` `imports` map without a file extension: `import { x } from '#platform/port/gateway'` resolves to `src/platform/port/gateway.ts`. A throwaway probe confirmed this form under Node type stripping, `tsc` and Vitest; a missing target fails `tsc` with TS2307. Relative imports still end in `.ts`.

Notes:

- Local Node is 24.22.1 while `engines` says `>=24.22.3` (no `engine-strict`), so the start checks can't prove the >= 24.22.3 criterion locally. CI uses `.nvmrc` (24.22.3).
- pre-commit 3.6.2 is installed, so the hooks use `language: system`, the pre-4.4 name of `unsupported`.
- knip treats exports, types, enum members, duplicates and unused import-map subpaths as errors. `#app/*` remains because tests use the composition modules; unused `#worker/*` was removed.
- `scripts/lib-probe.ts` remains a knip entry because `pnpm check:libs` uses it and it alone directly imports `testcontainers`. A separate knip audit excluding the probe found that dependency and the probe file; other dependencies were accounted for.
- `npm view typescript version` returned 7.0.2 on 2026-11-29; `typescript` is pinned to 7.0.2, `oxlint-tsgolint` to 7.0.2009 and `kysely-codegen` to 0.20.0.
- Lib probe (`pnpm check:libs`, `scripts/lib-probe.ts`, `skipLibCheck: false`): fastify, kysely, pg + @types/pg, zod, pino, prom-client, vitest, testcontainers, @testcontainers/postgresql, prettier, knip, oxlint, typescript and @types/node pass.
- kysely-codegen 0.20.0 fails the lib probe with TS2307 for its optional dialect peers `kysely-bun-sqlite` (`dist/introspector/dialects/kysely-bun-sqlite/kysely-bun-sqlite-dialect.d.ts:6`) and `@libsql/kysely-libsql` (`dist/introspector/dialects/libsql/libsql-dialect.d.ts:6`); no other probed package imports it.
- So its probe import is a comment (`tsc` can't scope lib checking per package; `@ts-expect-error` doesn't reach a `.d.ts`), and knip keeps `ignoreDependencies: ["kysely-codegen"]` (`scripts/db-types.ts` only resolves its CLI path, which knip doesn't see).
- kysely-codegen 0.20.0 calls `require("typescript").createSourceFile` (`dist/generator/parser/type-expression-parser.js:46`, for RawExpression nodes and string overrides), which TS 7.0.2 lacks, so its `typeMapping` option or string column overrides may need the `@typescript/typescript6` alias from "TypeScript 7 constraints".
- Tool package types: typescript (`./lib/version.cjs` + `version.d.cts`) and oxlint (`dist/index.d.ts`) are probed; oxlint-tsgolint has no types, so isn't importable.
- Floating-promise wiring check: a temporary `tests/floating-promise.test.ts` failed `pnpm lint` with `typescript(no-floating-promises): Promises must be awaited, add void operator to ignore.`, then the file was removed.
- oxlint `plugins` replaces the default set, so it lists `eslint` and `oxc` explicitly. On oxlint 1.95 the eslint rules stayed on without `eslint` listed, but the `oxc` correctness rules (e.g. `erasing-op`, `bad-comparison-sequence`) were off until added; `pnpm check:lint-config` guards both.
- `CLAUDE.md` is in `.prettierignore`: Prettier would rewrite the governance block's `*emphasis*` as `_emphasis_`. So this Commands section isn't format-checked either.

<!-- mz-gov:governance-policy v=0.64.4 start -->
<!-- source: governance-policy.md -->
## Development Governance Policy

This project records the *why* behind substantial design decisions and keeps AI-proposed decisions traceable and human-approved. The `govern` pipeline does the work; this policy says when to reach for it.

## When governance applies

Run `/govern <the decision>` for a change that is **substantial AND ambiguous** — both must hold.

- **Substantial** — it changes externally observable behavior, a public API or wire format, a data schema or migration, a dependency, a module boundary, or the security posture; or it is **hard to reverse** (a one-way door).
- **Ambiguous** — more than one reasonable approach a competent engineer could defend.

**Exempt** (no artifact needed): a behavior-preserving refactor; an objective improvement along a numeric axis (speedup, warning removal, dependency bump with no API change); a dev-invisible / tool-internal change; a throwaway prototype or spike.

When in doubt, run `/govern` — it tells you if no artifact is needed and records a one-line exemption note. Manufacturing ambiguity that isn't there is not the goal; skipping a genuine one-way door is the failure.

## Where artifacts live

Durable governance artifacts go in the repository, for you to commit:

- `docs/decisions/` — ADRs (a decision made; record the why)
- `docs/rfcs/` — RFC/RFD (a decision still open; structure the debate)
- `docs/design/` — design docs (a decision made; specify the build)

Transient pipeline state lives under `.mz/task/`. Keep it out of commits.

## AI-provenance and human sign-off (non-negotiable)

Every governed decision carries an AI-provenance block — the proposing **agent**, the exact **model id**, a **timestamp**, and the **trigger** — and a recorded **human sign-off**. An agent **proposes**; a human **approves**. A decision artifact without a recorded sign-off is **not done**.

## How to act (be proactive)

Before you encode a substantial, ambiguous design choice into code, invoke `/govern <the decision>` yourself. Do not silently bake such a decision into a diff and leave the reasoning unrecorded — surface it through the pipeline so it gets a real artifact and a human's name on it.
<!-- mz-gov:governance-policy end -->
