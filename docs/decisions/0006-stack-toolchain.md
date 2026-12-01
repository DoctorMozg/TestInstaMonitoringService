---
status: "proposed"
date: 2026-11-28
deciders: drmozg
consulted: govern critic panel (alternatives, reversibility, blast radius, assumptions)
informed: take-home reviewer
---

# Stack and TypeScript 7 toolchain

<!-- mz-gov:agdr start -->
agdr_id: agdr-2026-11-28-stack-toolchain
timestamp: 2026-11-28T12:00:00Z
agent: gov-artifact-writer
model: claude-opus-5-5
trigger: user-prompt
status: proposed
human_signoff: drmozg@2026-11-28T13:46:00Z
<!-- mz-gov:agdr end -->

## Links

Part of: [Backend architecture](../design/0001-backend-architecture.md)

Depends on: ADR-0001 (exec substrate), ADR-0002 (wait correlation), ADR-0003 (automation model),
ADR-0004 (process topology), ADR-0005 (send reliability), ADR-0007 (minor decisions)

## Context and Problem Statement

The user asked for the latest TypeScript with strict settings. TypeScript 7.0.2 (native Go
compiler, `npm view typescript version` returned 7.0.2 on 2026-11-28) ships no JavaScript compiler
API, so tools that import `typescript` (typescript-eslint, ts-node, ts-jest) break (research
§4-5). TS 6.x would keep them working but is ruled out by the "latest TypeScript" requirement.
Node 24 runs `.ts` files directly through type stripping if code uses only erasable syntax. The
backend needs an HTTP server that exposes the raw body for webhook signatures, SQL access that can
express `FOR UPDATE SKIP LOCKED`, partial unique indexes and advisory locks, and tests against a
real Postgres with controllable time. The installed Node is 24.22.1 (below the 24.22.3 security
release), pnpm 10.10.0, Docker 27.3.1. The project is not yet a git repository and has no CI.
Which tools do we pick on each axis, how do they fit TS 7, and how do we make the checks bind?

## Decision Drivers

- Strict checking that runs on TS 7, including `no-floating-promises` and `no-misused-promises`.
- SQL fidelity: SKIP LOCKED, partial indexes, CAS updates and advisory locks are used by the
  other ADRs and must be writable without a layer in between.
- Minimal build machinery; code that reads as plain TypeScript.
- No dependency on the removed TS compiler API.
- Time must be controllable in tests, including time compared inside SQL.
- Reviewer legibility: a take-home reviewer should read the code and the checks without learning a
  framework first.
- Day-to-day ergonomics: watch mode and fast test feedback.
- Dependencies are added only with the user's approval (project rule); each choice below is that
  request.

## Considered Options

Per axis (first listed is chosen):

- **Run and type-check:** Node >= 24.22.3 type stripping + `tsc --noEmit` (TS 7) · tsx/esbuild
  · compile with `tsc` to `dist/` · Bun or Deno runtime.
- **Lint and format:** Oxlint + tsgolint, Prettier, knip · typescript-eslint `strictTypeChecked`
  on the `@typescript/typescript6` alias · Biome · plain `tsc`, no type-aware linter · oxfmt or
  Biome as formatter.
- **Data access:** Kysely + `pg` + kysely-codegen · Drizzle ORM · Prisma · raw `pg` · pgtyped or
  sqlc.
- **Migrations:** `.sql` files via a custom Kysely `MigrationProvider` · TS migration modules
  wrapping `sql` · a dedicated tool such as dbmate.
- **HTTP:** Fastify 5 · Express 5 · Hono 4 on `@hono/node-server` · `node:http`.
- **Validation:** Zod 4 · TypeBox · Valibot.
- **Time source:** `Clock` bound as a parameter, system clock in prod · Postgres `now()` as the
  single source · hybrid `Clock` that reads the DB time.
- **Tests:** Vitest + Testcontainers Postgres + injected `Clock` · `node:test` + Testcontainers
  · Vitest with pg-mem, PGlite or mocks · docker-compose Postgres.
- **Logging:** Pino with AsyncLocalStorage context · hand-rolled structured JSON to stdout.
- **Package manager:** pnpm · npm · Bun.

## Decision Outcome

Chosen: the first option on each axis. Each axis wins on a driver:

| Axis | Wins because |
|---|---|
| Run: type stripping | no build step, stack traces match source |
| Lint: Oxlint + tsgolint | near-complete type-aware coverage (incl. `no-floating-promises`) natively on TS 7; Biome's equivalents are nursery |
| Data: Kysely | SQL-first with typed dynamic composition vs Drizzle/Prisma; builder plus codegen types vs raw `pg`, pgtyped/sqlc; ADR SQL appears in code nearly verbatim |
| Migrations: `.sql` provider | SQL stays in the files the ADRs quote; ~20 lines instead of a second tool |
| HTTP: Fastify | `close()` answers 503 to new requests and drains in-flight ones, and Pino is native; the margin over Hono and Express 5 is small |
| Validation: Zod | one definition language for step schemas and HTTP bodies; refinements and cross-field checks vs TypeBox; ecosystem vs Valibot |
| Time: Clock parameter | tests drive any time predicate, in code and in SQL, with no sleeping and no DB clock |
| Tests: Vitest | watch mode, reporter, Oxlint `vitest` rules, `vi` spies |
| Logging: Pino | JSON by default, native Fastify integration |
| Package manager: pnpm | installed, strict node_modules, `pnpm check` scripts |

### Time (rule owned here)

- All business time comes from the injected `Clock` and reaches SQL as a bound parameter
  (`run_at <= $now`, `lease_until < $now`, window guards, budgets). Every timestamp column,
  `created_at` and `finished_at` included (definition ordering reads `created_at`, job retention
  `finished_at`, ADR-0008 row 21), is written from the
  Clock; migrations declare no time `DEFAULT`. The production `Clock` reads the system clock and
  lives in `src/clock/`, which also exports a monotonic stopwatch. Elapsed time for latency
  metrics is measured with it, not with `performance.now()`.
- A script in `pnpm check:fast` enforces it. It fails on `now()`, `current_timestamp`,
  `clock_timestamp()`, `statement_timestamp()`, `transaction_timestamp()`, `localtimestamp`,
  `'now'::` and Kysely `fn('now')` (with or without a type argument, as in `fn<Date>("now")`) in
  `src/**`, matched case-insensitively, with either quote style and optional whitespace; on any
  `DEFAULT now()`, `DEFAULT current_timestamp` or other `DEFAULT <time function>` in
  `migrations/*.sql`; and on `Date.now()`, `new Date()` with no argument and `performance.now()`
  outside `src/clock/`. Prettier runs over the seed files before the script checks them, so
  formatting cannot hide a match. Host-time bans live in this script,
  not in an Oxlint rule (UNVERIFIED that Oxlint offers a restricted-syntax rule; check before
  moving them).
- Meta event times (webhook `timestamp`, IG Comment `timestamp`; message `created_time` only on
  Conversations API reads) are normalized to `timestamptz` on write; the raw payload stays in
  `inbox_events`. Our own times (`started_at`, `opened_at`) come
  from the Clock. Comparing the two allows a skew margin of 5 s, a judgment call kept as a config
  value. Each source field's unit (ms, s, ISO string) is named in code and covered by one fixture
  test built from a real payload shape (UNVERIFIED: the unit of each field and whether each field
  exists in the webhook payload; `entry.time` is the fallback; confirm from a real payload at
  scaffold).
- Replica skew: every replica reads its own system clock. Assumption: NTP keeps hosts within 1 s
  of each other, well inside the 60 s lease (ADR-0001) and the 5 s skew margin. If that fails,
  leases and windows misfire by the skew, so the host setup must run NTP (chrony or the platform's
  time sync).
- Affected: ADR-0001 (claim by `run_at`, lease expiry), ADR-0002 (timeout job, promotion guards,
  `prompt_send_lag`, reply-vs-timeout race suite), ADR-0005 (7 d / 24 h guards, `sends_paused_until`,
  the token-bucket `pr_refilled_at = $now` update). Because tests pass `Clock` values instead of
  sleeping or backdating rows, a fake clock drives the race suites. Vitest fake timers are not
  needed, and would not control `AbortSignal.timeout` anyway.

### Toolchain

- tsconfig: `strict`, `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`,
  `noImplicitOverride`, `noPropertyAccessFromIndexSignature`, `verbatimModuleSyntax`,
  `erasableSyntaxOnly`, `rewriteRelativeImportExtensions`, `module`/`moduleResolution: nodenext`,
  `types: ["node"]`, `skipLibCheck: true`; `#` subpath imports instead of `paths`.
  `skipLibCheck` is there because dependency `.d.ts` files (Kysely, Zod, Fastify, Pino, Vitest,
  Testcontainers) all pass through tsc 7, and TS 7 type breaks such as `Buffer` vs `Uint8Array`
  would otherwise fail on code we do not own. The project keeps it `true`; the one-off
  confirmation below runs with `--skipLibCheck false` to see which packages break.
- Lint: Oxlint `--type-aware --deny-warnings` with the `typescript`, `unicorn`, `import`,
  `promise`, `node` and `vitest` plugins. The promise-safety and `no-unsafe-*` rules are
  implemented in tsgolint. Prettier formats; knip finds unused files and exports.
- tsgolint bundles its own TS 7.x compiler, so lint and `tsc` can diverge after a TS bump. TS
  upgrades wait for a tsgolint release that matches.
- Node must be upgraded to >= 24.22.3 before scaffolding. Follow-ups: `engines` pin with pnpm
  `engine-strict` (or `.nvmrc`), and a Commands section in CLAUDE.md.

### Enforcement

Preconditions (scaffolding steps, not yet done): `git init`; pre-commit >= 4.4 installed (needed
for `language: unsupported`); `pre-commit install`.

- `pnpm check:fast` is the commit hook and needs no Docker: `tsc --noEmit`, Oxlint, knip,
  `prettier --check`, the Clock script, and ADR-0004's import-direction script (which also
  enforces the Kysely containment rule below).
- `pnpm check` is for CI: `check:fast` plus `pnpm db:types:check`, the Vitest suites on
  Testcontainers, and the start checks. A start check passes when the process boots, `/healthz`
  answers 200 and SIGTERM exits it with code 0.
- Hooks for tsc, knip and type-aware Oxlint use `pass_filenames: false`, because they need the
  whole program. CI is GitHub Actions running `pnpm check` with Docker available (chosen target;
  the workflow is a scaffolding step).
- `pnpm db:migrate` (`src/app/migrate.ts`) is the one-shot pre-deploy step, run before new code
  starts (ADR-0004); Testcontainers suites call the same entry point. It lives in `app/`, the
  composition root, because it needs both `db/` (the migrator) and `jobs/`, and `db/` may import nothing internal (ADR-0004). It first runs ADR-0001's
  payload-version query (the SQL is owned by `jobs/`) and fails the deploy if a removed reader
  still has live jobs.

### Data access (Kysely)

- `forUpdate().skipLocked()` and the typed `sql` template cover SKIP LOCKED, advisory locks and
  partial indexes. The claim query needs `FOR UPDATE OF jobs`: use Kysely's `of` form if it
  exists (UNVERIFIED), else the `sql` template.
- Row types: kysely-codegen runs against a Testcontainers Postgres that has had the migrations
  applied, with an explicit `--out-file src/db/types.ts` (the default output is inside
  `node_modules`). The file is committed and is the single source of row types for every ADR.
  `pnpm db:types:check` regenerates and diffs it in `pnpm check` (CI); the commit hook does not
  need Docker. The Testcontainers Postgres image tag and the kysely-codegen version are pinned,
  and the target is one Postgres major (pinned in the same place; scaffolding picks it).
- CHECK-constrained `text` status columns come out of codegen as plain `string`. Their unions
  live in `src/db/enums.ts` as `as const` arrays, and a Testcontainers test compares each array
  with its CHECK constraint. (A codegen override may exist; UNVERIFIED, check kysely-codegen docs
  at scaffold.)
- Pools: `pg.Pool` `max` per role comes from config, not the `pg` default of 10 (ADR-0004's
  connection budget). The api has an ingest pool of 8 and a management pool of 2 per replica; the
  worker has 5. The ingest pool's checkout uses `connectionTimeoutMillis` of 1 s; the worker and
  management pools keep the `pg` default (no checkout timeout). The ingest insert and its
  `process_inbox` enqueue run as one SQL statement under `SET LOCAL statement_timeout = '2s'`.
- Migrations are plain `.sql` files in `migrations/`, run by a small custom Kysely
  `MigrationProvider` (`getMigrations()` returning `up` functions that execute the file). Kysely's
  `FileMigrationProvider` only loads JS/TS modules, so it cannot load `.sql`. TS modules wrapping
  `sql` would put the SQL inside strings, away from where the other ADRs quote it; dbmate is a
  second tool and runtime for what a ~20-line provider does. History tables are
  `kysely_migration` and `kysely_migration_lock`.
- Forward-only: there are no down files; a rollback is a new forward migration. Schema changes
  follow expand-then-contract across deploys (ADR-0001). Kysely runs each Postgres migration in a
  transaction, so `CREATE INDEX CONCURRENTLY` will need a non-transactional escape (a later
  decision, not built now).
- Containment: only `src/db` and `src/jobs/` import `kysely` and `#db/types`; ADR-0004's
  import-direction script fails on any other import. All other DB-touching code goes through
  `src/db` repositories, which return domain types and expose the transaction as an opaque unit
  of work. If Kysely is replaced, the SQL and the migrations carry over unchanged, and the new
  tool's history table is seeded from `kysely_migration` (applied file names) before its first
  run.

### HTTP and validation

- Zod is the only validator. Fastify JSON-Schema route validation and type-provider packages are
  not used. Handlers parse with Zod, and the API formats its own error envelope through
  `setErrorHandler` instead of shipping Fastify's default.
- Registries (ADR-0003) type against Zod directly. Typing them against the Standard Schema
  interface was considered and rejected as YAGNI. Zod is a pervasive dependency by design.
  `toJSONSchema` is not published, so it is not a contract.
- The raw body is not a Fastify-only feature (Hono has `c.req.arrayBuffer()`, Express 5
  `express.raw()`), so it does not drive the choice.
- Webhook route: a buffer content-type parser (`parseAs: 'buffer'`) is registered inside a plugin
  that contains only the webhook route, because parsers are encapsulated per plugin scope. The
  management routes in the same process keep the default JSON parser. The route sets an explicit
  `bodyLimit` (Fastify's default is 1 MiB, enforced before parsing).
- Fastify installs no signal handlers. The app calls `fastify.close()` on SIGTERM (after the
  `/readyz` flip, ADR-0004), which answers 503 to new requests and waits for in-flight ones. This
  covers the `api` role only; the worker drain is owned by ADR-0001 and ADR-0004.

### Tests and logging

- Testcontainers starts Postgres per suite. PGlite is single-connection, so it cannot exercise
  concurrent `SKIP LOCKED` or advisory locks.
- Vitest compiles TS itself rather than using Node type stripping, so a green suite does not prove
  that Node can run the code. `pnpm check` also starts `node src/app/worker.ts` and
  `node src/app/api.ts` (start checks, pass criterion under Enforcement). Each suite file gets its
  own container; scaffolding may move to one container with a database per suite if startup time
  hurts.
- Pino writes JSON. An AsyncLocalStorage context is set by the jobs runner for each claimed job
  and by the Fastify request hook for each request, so run, job and account ids appear on every
  line. Message text and tokens are never logged.

## Consequences

### Good

- Nothing in the toolchain needs the TS compiler API, so TS 7 upgrades are not blocked by a
  linter or runner (beyond the tsgolint pairing above).
- `tsc --noEmit` plus type-aware Oxlint catch floating promises and unsafe `any` flows, the bug
  class most likely in async job code.
- Claim query, CAS and partial unique index appear in code nearly verbatim.
- One time source makes the race suites deterministic. The widened script checks the listed patterns; time read some other way (a library call, a dependency) is still caught only by review.

### Bad

- Oxlint has no `strictTypeChecked` preset and lacks a few type-aware typescript-eslint rules
  (the exact ones are unidentified; list them once the Oxlint config exists). The rule list is
  curated by hand.
- Type stripping forbids enums, namespaces and constructor parameter properties.
- Testcontainers needs Docker locally and in CI.
- Kysely is a query builder, not an ORM: no entity mapping and more SQL to write.
- Enforcement is vacuous until the git, pre-commit and CI preconditions exist.

### Affected components

- All DB-touching code (ADR-0001..0005): goes through `src/db` repositories (only `src/db` and
  `src/jobs/` import `kysely` and `#db/types`), writes `.sql` migrations, takes `Clock` for any
  time predicate.
- ADR-0004: Fastify plugin layout, Zod error envelope, webhook parser scope; pool config per role
  and the ingest `statement_timeout` set here; its import-direction script enforces the Kysely
  containment rule owned here and runs in `pnpm check:fast`, and its `/healthz`, `/readyz` and pre-deploy `pnpm db:migrate` are called
  from `pnpm check` and the start checks.
- `worker` role: no Fastify; serves `/healthz` from a `node:http` server, and shares Pino
  context, Clock and `src/db`.
- ADR-0001 pg-boss fallback relies on Kysely (`fromKysely`); replacing Kysely removes that exit.
- Test suites in every ADR: Vitest + Testcontainers + Clock.

### Reversibility

All axes are two-way doors. The persisted state this ADR creates is the migration history
(`kysely_migration`) and the normalized Meta times, which are stored as `timestamptz`
(Meta's instant converted, whatever wording other ADRs use for "as received"). A unit error in
that conversion can be backfilled only within the 30-day `inbox_events` retention, so the
per-field fixture test must pass before the first production write.

| Axes | Class | Cost to change |
|---|---|---|
| Oxlint, Prettier, knip, Pino, pnpm, Vitest, tsconfig strictness | cheap, config-sized | an afternoon; relaxing strictness is a config edit, adopting it late would be a retrofit |
| Fastify | days once the backend exists | few routes now; each added plugin and hook raises the cost |
| Zod | days to a week once the backend exists | every registered step and trigger holds a schema, and stored definitions and job payloads are parsed by it (gated by the ADR-0003 and ADR-0001 fixtures); replacing it touches all of them |
| Kysely | days once the backend exists | `DB` types, `Transaction<DB>` handles and the pg-boss `fromKysely` path, confined to `src/db` and `src/jobs/` by the import script; plain-SQL migrations carry over, history table re-seeded |

### Confirmation

- `pnpm check:fast` passes in the hook (no Docker) and `pnpm check` passes in CI.
- Time rule: one seeded bypass per pattern fails the script, then is removed: each SQL function
  and `fn('now')` form in `src/**`, `DEFAULT now()` and `DEFAULT current_timestamp` (including on
  `created_at`) in `migrations/*.sql`, `Date.now()`, bare `new Date()` and `performance.now()`
  outside `src/clock/`.
- Containment: a seeded `kysely` import outside `src/db` and `src/jobs/` fails the import script.
- Pools: a test asserts `pg.Pool` `max` per role (ingest 8, management 2, worker 5) from config,
  and a forced slow ingest through the real ingest function fails with SQLSTATE 57014 within
  about 2 s (a bare `SHOW statement_timeout` is not enough).
- `pnpm db:types:check` fails when a migration changes without regenerating `src/db/types.ts`;
  the codegen output excludes `kysely_migration` and `kysely_migration_lock` (verify at scaffold).
- A test file with a floating promise fails lint (rule wiring check, then removed).
- Start checks: `node src/app/worker.ts` and `node src/app/api.ts` start without a build on Node
  >= 24.22.3, answer `/healthz` and exit 0 on SIGTERM.
- A route test posts a raw body to the webhook route and reads the exact bytes, while a management
  route in the same app still parses JSON.
- After installing the chosen set, `tsc --noEmit --skipLibCheck false` runs on a file that imports
  each package; failing packages are recorded in this ADR.
- `npm view typescript version` is rechecked before pinning.

## Pros and Cons of the Options

### Run

- Type stripping: no build, stack traces match source. Erasable syntax only.
- tsx/esbuild: accepts enums and decorators. Extra dependency doing what Node now does.
- `dist/`: fastest startup, any syntax. A build step and source maps for no gain here.
- Bun or Deno: rejected, since CLAUDE.md fixes Node and the reviewer expects the common runtime.

### Lint and format

- Oxlint + tsgolint: native on TS 7, 60-61 of 62-63 type-aware rules (docs and README disagree), fast. No strict preset.
- typescript-eslint `strictTypeChecked`: most complete rules. Peer `typescript <6.1`, so it needs
  the TS 6 alias next to TS 7. The "different compiler than `tsc`" con applies to both options
  after upgrades, since tsgolint pins its own TS 7.x.
- Biome: one tool for lint and format. `noFloatingPromises` still in nursery; weakest type-aware
  coverage.
- Plain `tsc` only: zero lint dependencies. No `no-floating-promises` or `no-misused-promises`.
- oxfmt, Biome formatter: rejected, Prettier is the stable default and costs nothing extra.

### Data access

- Kysely: typed SQL builder, `skipLocked`, raw `sql` escape hatch, codegen from the DB, plain-SQL
  migrations, and pg-boss's documented Kysely adapter (`fromKysely`) for the ADR-0001 fallback
  (UNVERIFIED: that no Drizzle adapter exists; check pgboss.io/api/adapters). Verbose for simple
  CRUD; migrator needs a custom provider for `.sql`.
- Drizzle: supports SKIP LOCKED (`.for('update', { skipLocked: true })`, found in source on
  `main`, undocumented) and partial indexes (`index().on(...).where(sql...)`, documented).
  The differentiator is where the schema lives. Drizzle defines it in TS and generates migration
  SQL with drizzle-kit; Kysely is SQL-first, with types read from the migrated DB. With SQL-first
  the schema stays plain SQL that the other ADRs quote, and the exit path is simple. Drizzle may
  also offer a database-first `drizzle-kit pull` (UNVERIFIED, from memory; check the drizzle-kit
  docs). Even then it would add a generated TS schema beside the SQL, which is a second copy of
  the schema. Also, v1.0 is still RC (npm `rc` 1.0.0-rc.6; `latest` is 0.45.4).
- Prisma: productive CRUD. Latest is an 8.0 RC, no SKIP LOCKED in its query API, generated client's
  erasable-syntax safety unverified.
- Raw `pg`: zero abstraction. Row types and composition by hand.
- pgtyped, sqlc: typed static `.sql` queries. Dynamic composition (optional filters, variable
  `IN` lists, the claim query's per-kind and per-account predicates) fits them poorly.

### Migrations

- `.sql` files via a custom provider: SQL stays in the files the ADRs quote, for about 20 lines of
  code. Costs a hand-written `MigrationProvider`.
- TS modules wrapping `sql`: Kysely's stock loader works, but the SQL sits inside strings.
- dbmate: a mature SQL-file runner, but a second tool and runtime, and its history table is not
  Kysely's.

### HTTP

- Fastify: mature, `close()` with 503-on-closing, Pino built in. Costs: a plugin model to learn
  and a plugin-scoped buffer parser for the webhook route. The edge over the others is small.
- Express 5: familiar, `express.raw()` gives raw bodies. Shutdown draining is hand-written, and the
  logger comes via `pino-http`.
- Hono: small and portable, `c.req.arrayBuffer()` gives raw bodies. Graceful shutdown on Node is
  hand-written.
- `node:http`: no dependency. Routing, parsing and validation by hand.

### Validation

- Zod 4: one language for step schemas and HTTP. Larger
  than Valibot. Fastify does not take Zod natively: Fastify validates with Ajv on JSON Schema, so
  Zod needs a type-provider package or `toJSONSchema` glue. We take neither and parse in handlers
  (the webhook body is a Buffer anyway).
- TypeBox: JSON Schema first and plugs into Fastify natively, which removes that integration cost.
  Less ergonomic for definition validation (refinements, cross-field checks), and the registries
  would hold JSON Schema objects. Zod wins on the definition ergonomics, TypeBox on HTTP wiring.
- Valibot: tiny. Smaller ecosystem.

### Time source

- `Clock` as a parameter (chosen): tests pass any instant, including into SQL, so predicates are
  testable without sleeping. Cost: the script must enforce the discipline, and replicas rely on
  NTP (see Time).
- Postgres `now()` as the single source: no replica skew and no host-clock dependency. But tests
  cannot control it without backdating rows or a DB-side override, and time would hide inside
  the SQL the other ADRs quote.
- Hybrid `Clock` that reads DB time: one clock for all replicas and a controllable fake. Costs a
  round trip (or a cached offset) per read, and gives pure code such as window guards a DB
  dependency.

### Tests

- Vitest + Testcontainers: real Postgres semantics, `globalSetup` for the container, reporter and
  watch mode, Oxlint `vitest` rules, `vi` spies. Docker needed.
- `node:test`: built in, and it runs through the same type-stripping loader as production, so a
  green suite also proves Node can run the code. It fits minimal machinery well; the margin is
  small. Cons: less polished watch mode and reporter, and `mock` is more verbose than `vi`; the
  Docker need is the same.
- Mocked DB, pg-mem, PGlite: fast, but cannot prove locking or isolation, the thing under test.
- docker-compose Postgres: rejected; a manual lifecycle that Testcontainers automates.

### Logging and package manager

- Pino: structured JSON, ALS-friendly. A hand-rolled JSON logger avoids a dependency but rebuilds
  levels and Fastify integration.
- pnpm: strict dependency tree, installed. npm needs no extra install; Bun adds a second runtime.

## More Information

- Related ADRs: execution substrate (SQL claim query, transactional enqueue; its pg-boss
  fallback relies on Kysely `fromKysely`), wait correlation (advisory xact lock, partial unique
  index, Clock-driven race suite), process topology (Fastify ingest route), automation model (Zod
  definitions, no enums), send reliability (fake platform in tests, Clock-based guards).
- Evidence: npm registry data, the Oxc/tsgolint docs, Fastify, Kysely and Drizzle sources and docs
  and pg-boss's adapters page, all read on 2026-11-28; claims not confirmed there are marked
  UNVERIFIED in the text.
- UNVERIFIED: that the `kysely-codegen` output survives `erasableSyntaxOnly`; that `tsgolint`
  tracks the same TS 7.x as `tsc`; full-icu defaults in official Node binaries.
- Revisit if: typescript-eslint ships TS 7 support; TS 7.1 changes stripping-relevant flags;
  tsgolint's bundled TS version diverges from `tsc`; Kysely 1.0 breaks the API or the pg-boss
  fallback is taken; Drizzle 1.0 goes stable and the schema-in-TS trade looks different.

## Provenance / Links

- **Historical status (2026-11-28)**: implementation pending — no commit or PR linked yet (not a git repository).
- **Current implementation**: a v1 implementation exists on the integration branch; see the [README](../../README.md) for deferred features.
- **Decision recorded**: 2026-11-28T13:51:21Z
- **Human sign-off**: drmozg@2026-11-28T13:46:00Z
- **Amendment** (D1 panel follow-ups: migrate.ts in app/, dead subscription_check handling, ADR-0008 rows 15-19 and ingest batching, as applicable): signed drmozg@2026-11-28T16:11:23Z
- **Amendment** (D1 consistency pass: subscription_check account_id and listDead exclusion, counters pre-created at 0, dead unknown send treated as delivered, NUL stripped at ingest, text alignments): signed drmozg@2026-11-28T18:00:22Z
