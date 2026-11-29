// Type-checked with skipLibCheck false by `pnpm check:libs` (ADR-0006 lib probe).
// Not importable: oxlint-tsgolint ships only a binary, no types or exports.
import type { EventEmitter } from 'node:events';
import type { FastifyInstance } from 'fastify';
import type { Kysely } from 'kysely';
import type { Pool } from 'pg';
import type { ZodType } from 'zod';
import type { Logger } from 'pino';
import type { Registry } from 'prom-client';
import type { TestContext } from 'vitest';
import type { GenericContainer } from 'testcontainers';
import type { PostgreSqlContainer } from '@testcontainers/postgresql';
// excluded, fails skipLibCheck false (see CLAUDE.md): import type { Config as KyselyCodegenConfig } from 'kysely-codegen';
import type { Options as PrettierOptions } from 'prettier';
import type { KnipConfig } from 'knip';
import type { OxlintConfig } from 'oxlint';
import type * as typescript from 'typescript';

export type LibProbe = [
  EventEmitter,
  FastifyInstance,
  Kysely<Record<string, never>>,
  Pool,
  ZodType,
  Logger,
  Registry,
  TestContext,
  GenericContainer,
  PostgreSqlContainer,
  PrettierOptions,
  KnipConfig,
  OxlintConfig,
  typeof typescript,
];
