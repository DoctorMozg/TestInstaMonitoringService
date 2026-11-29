// These lists mirror the CHECK constraints in migrations/; schema.test.ts compares them.
export const PLATFORMS = ['instagram'] as const;
export type Platform = (typeof PLATFORMS)[number];

export const SEND_STATES = ['active', 'paused_abuse', 'reauth_required', 'offboarded'] as const;
export type SendState = (typeof SEND_STATES)[number];

export const RUN_STATUSES = ['active', 'ended', 'failed', 'cancelled'] as const;
export type RunStatus = (typeof RUN_STATUSES)[number];

export const RUN_END_REASONS = [
  'completed',
  'timed_out',
  'invalid_exhausted',
  'queue_full',
  'window_guard',
  'policy_migration',
  'send_failed',
  'window_closed',
  'cancelled',
] as const;
export type RunEndReason = (typeof RUN_END_REASONS)[number];

export const RUN_STATUS_REASONS = {
  ended: [
    'completed',
    'timed_out',
    'invalid_exhausted',
    'queue_full',
    'window_guard',
    'policy_migration',
  ],
  failed: ['send_failed', 'window_closed'],
  cancelled: ['cancelled'],
} as const satisfies Record<Exclude<RunStatus, 'active'>, readonly RunEndReason[]>;

export const WAIT_STATUSES = [
  'queued',
  'open',
  'satisfied',
  'timed_out',
  'cancelled',
  'expired',
] as const;
export type WaitStatus = (typeof WAIT_STATUSES)[number];

export const WAIT_END_REASONS = [
  'answered',
  'timed_out',
  'invalid_exhausted',
  'send_failed',
  'window_closed',
  'window_guard',
  'queue_full',
  'cancelled',
  'policy_migration',
] as const;
export type WaitEndReason = (typeof WAIT_END_REASONS)[number];

export const PROMPT_KINDS = ['private_reply', 'dm'] as const;
export type PromptKind = (typeof PROMPT_KINDS)[number];

export const CHANNELS = ['public_reply', 'private_reply', 'dm'] as const;
export type Channel = (typeof CHANNELS)[number];

export const STEP_EXECUTION_STATUSES = ['in_flight', 'succeeded', 'failed', 'unknown'] as const;
export type StepExecutionStatus = (typeof STEP_EXECUTION_STATUSES)[number];

export const STEP_ERROR_CLASSES = [
  'retryable',
  'ambiguous',
  'rate_limited',
  'abuse_warning',
  'window_closed',
  'already_done',
  'permanent',
  'expired',
] as const;
export type StepErrorClass = (typeof STEP_ERROR_CLASSES)[number];

export const EXTERNAL_ID_KINDS = ['comment_id', 'mid'] as const;
export type ExternalIdKind = (typeof EXTERNAL_ID_KINDS)[number];

export const EVENT_KINDS = ['comment', 'message', 'echo', 'message_edit', 'other'] as const;
export type EventKind = (typeof EVENT_KINDS)[number];

export const ROUTING_OUTCOMES = [
  'started',
  'no_match',
  'deduped',
  'shadowed',
  'disabled',
  'account_inactive',
  'answered',
  'invalid',
  'unmatched',
] as const;
export type RoutingOutcome = (typeof ROUTING_OUTCOMES)[number];

export const DISABLED_MODES = ['stop_new_runs', 'cancel_in_flight'] as const;
export type DisabledMode = (typeof DISABLED_MODES)[number];

export const JOB_STATUSES = ['queued', 'running', 'done', 'dead'] as const;
export type JobStatus = (typeof JOB_STATUSES)[number];

export const JOB_KIND_VALUES = [
  'process_inbox',
  'wait_timeout',
  'reroute_unmatched',
  'execute_step',
  'send_prompt',
  'send_retry_prompt',
  'cancel_runs',
  'subscription_check',
  'retention_sweep',
] as const;
export type JobKind = (typeof JOB_KIND_VALUES)[number];
