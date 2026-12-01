import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import { withTx, type Db } from '#db/connection';
import { createCancelRunsHandler } from '#engine/cancel-runs';
import { createExecuteStepHandler } from '#engine/handlers/execute-step';
import { createSendPromptHandler } from '#engine/handlers/send-prompt';
import { createSendRetryPromptHandler } from '#engine/handlers/send-retry-prompt';
import { createWaitTimeoutHandler } from '#engine/handlers/wait-timeout';
import { registerEngineOnDead } from '#engine/on-dead';
import type { EngineConfig } from '#engine/send';
import type { JobKind } from '#jobs/kinds';
import { createOnDeadRegistry, type OnDeadRegistry } from '#jobs/dead';
import { complete } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';
import type { PlatformGateway } from '#platform/port/gateway';
import type { RoutingDeps } from '#routing/comment-routing';
import { createProcessInboxHandler, createRerouteUnmatchedHandler } from '#routing/router';
import type { Config } from './config.ts';

type Dependencies = {
  db: Db;
  clock: Clock;
  log: Logger;
  gateway: PlatformGateway;
  config: Config;
  hooks: OnDeadRegistry;
};

export function engineConfigFrom(config: Config): EngineConfig {
  return {
    skewMs: config.skewMarginMs,
    buckets: config.buckets,
    adapterTimeoutMs: config.adapterTimeoutMs,
    defaultThrottlePauseMs: config.defaultThrottlePauseMs,
    abuse1996PauseMs: config.abuse1996PauseMs,
    halfRateMs: config.halfRateMs,
    usagePauseThreshold: config.usagePauseThreshold,
    inactiveRescheduleMs: config.inactiveRescheduleMs,
    ambiguousDmDelayMs: config.ambiguousDmDelayMs,
    ambiguousReplyDelayMs: config.ambiguousReplyDelayMs,
    alreadyRepliedPattern: config.alreadyRepliedPattern,
    promotion: { quietMs: config.promotionQuietMs, skewMs: config.skewMarginMs },
    queueCap: config.waitQueueCap,
  };
}

export function routingDepsFrom(deps: Dependencies): RoutingDeps {
  return {
    db: deps.db,
    clock: deps.clock,
    log: deps.log,
    hooks: deps.hooks,
    config: {
      skewMs: deps.config.skewMarginMs,
      queueCap: deps.config.waitQueueCap,
      promotion: { quietMs: deps.config.promotionQuietMs, skewMs: deps.config.skewMarginMs },
    },
  };
}

export function createJobHandlers(deps: Dependencies): Partial<Record<JobKind, JobHandler>> {
  const routing = routingDepsFrom(deps);
  const engine = { ...deps, config: engineConfigFrom(deps.config) };
  const notBuiltInV1: JobHandler = async ({ job, clock, log }) => {
    const result = await withTx(deps.db, (tx) => complete(tx, job, clock.now()));
    if (result === 'lease_lost') log.warn({ job_kind: job.kind }, 'maintenance job lease lost');
    else log.warn({ job_kind: job.kind }, 'job kind is not built in v1; completed without work');
  };
  return {
    process_inbox: createProcessInboxHandler(routing),
    reroute_unmatched: createRerouteUnmatchedHandler(routing),
    execute_step: createExecuteStepHandler(engine),
    send_prompt: createSendPromptHandler(engine),
    send_retry_prompt: createSendRetryPromptHandler(engine),
    wait_timeout: createWaitTimeoutHandler(engine),
    cancel_runs: createCancelRunsHandler(engine),
    retention_sweep: notBuiltInV1,
    subscription_check: notBuiltInV1,
  };
}

export function registerAllOnDead(deps: {
  log: Logger;
  config: Config;
  clock: Clock;
}): OnDeadRegistry {
  const hooks = createOnDeadRegistry();
  registerEngineOnDead(hooks, {
    log: deps.log,
    config: engineConfigFrom(deps.config),
    clock: deps.clock,
  });
  return hooks;
}
