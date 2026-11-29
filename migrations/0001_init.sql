-- The whole v1 schema; CHECK value lists follow the array order in src/db/enums.ts.
-- Kysely runs it in one transaction. jobs stays the last CREATE TABLE so schema.test.ts can fail it late.

CREATE TABLE automations (
  id uuid PRIMARY KEY,
  account_id text NOT NULL,
  name text NOT NULL,
  current_version_id uuid NOT NULL,
  priority int NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL,
  disabled_mode text NULL CONSTRAINT automations_disabled_mode_check CHECK (disabled_mode IN ('stop_new_runs', 'cancel_in_flight'))
);

CREATE INDEX automations_enabled_account_idx ON automations (account_id) WHERE disabled_mode IS NULL;

CREATE TABLE automation_versions (
  id uuid PRIMARY KEY,
  automation_id uuid NOT NULL REFERENCES automations (id),
  version int NOT NULL,
  definition jsonb NOT NULL,
  created_at timestamptz NOT NULL,
  UNIQUE (automation_id, version),
  -- Target of runs' composite FK, so a run's version must belong to its automation.
  UNIQUE (automation_id, id)
);

-- Deferred so an automation can be inserted before its first version in one transaction.
ALTER TABLE automations
  ADD CONSTRAINT automations_current_version_id_fkey FOREIGN KEY (current_version_id)
  REFERENCES automation_versions (id) DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE accounts (
  id uuid PRIMARY KEY,
  platform text NOT NULL CONSTRAINT accounts_platform_check CHECK (platform = 'instagram'),
  account_id text NOT NULL,
  send_state text NOT NULL CONSTRAINT accounts_send_state_check CHECK (send_state IN ('active', 'paused_abuse', 'reauth_required', 'offboarded')),
  sends_paused_until timestamptz NULL,
  pr_tokens numeric NOT NULL,
  pr_refilled_at timestamptz NOT NULL,
  send_tokens numeric NOT NULL,
  send_refilled_at timestamptz NOT NULL,
  rate_factor numeric NOT NULL,
  rate_until timestamptz NULL,
  paused_reason text NULL,
  UNIQUE (platform, account_id)
);

-- The app-wide row (ADR-0005): its buckets and pause apply to every account.
INSERT INTO accounts (id, platform, account_id, send_state, sends_paused_until, pr_tokens, pr_refilled_at, send_tokens, send_refilled_at, rate_factor, rate_until, paused_reason)
VALUES ('00000000-0000-0000-0000-000000000000', 'instagram', '*', 'active', NULL, 0, '1970-01-01T00:00:00Z', 0, '1970-01-01T00:00:00Z', 1, NULL, NULL);

CREATE TABLE inbox_events (
  id uuid PRIMARY KEY,
  platform text NOT NULL,
  account_id text NULL,
  event_kind text NOT NULL CONSTRAINT inbox_events_event_kind_check CHECK (event_kind IN ('comment', 'message', 'echo', 'message_edit', 'other')),
  external_id text NOT NULL,
  event_at timestamptz NOT NULL,
  received_at timestamptz NOT NULL,
  sender_id text NULL,
  payload jsonb NOT NULL,
  routing_outcome text NULL CONSTRAINT inbox_events_routing_outcome_check CHECK (routing_outcome IN ('started', 'no_match', 'deduped', 'shadowed', 'disabled', 'account_inactive', 'answered', 'invalid', 'unmatched')),
  routed_at timestamptz NULL,
  redacted_at timestamptz NULL,
  decode_error text NULL,
  UNIQUE (platform, external_id)
);

CREATE INDEX inbox_events_received_at_idx ON inbox_events (received_at);
CREATE INDEX inbox_events_unmatched_redact_idx ON inbox_events (received_at) WHERE routing_outcome = 'unmatched' AND redacted_at IS NULL;
CREATE INDEX inbox_events_unmatched_reroute_idx ON inbox_events (platform, account_id, sender_id, event_at) WHERE routing_outcome = 'unmatched';
CREATE INDEX inbox_events_account_outcome_page_idx ON inbox_events (account_id, routing_outcome, received_at DESC, id DESC);
CREATE INDEX inbox_events_account_page_idx ON inbox_events (account_id, received_at DESC, id DESC);

CREATE TABLE runs (
  id uuid PRIMARY KEY,
  automation_id uuid NOT NULL REFERENCES automations (id),
  automation_version_id uuid NOT NULL,
  platform text NOT NULL,
  -- No FK: tables refer to accounts by (platform, account_id) text (ADR-0008 row 4).
  account_id text NOT NULL,
  trigger_comment_id text NOT NULL,
  trigger_parent_comment_id text NULL,
  post_id text NOT NULL,
  contact_igsid text NOT NULL,
  trigger_author_id text NOT NULL,
  trigger_comment_at timestamptz NOT NULL,
  trigger_key text NOT NULL UNIQUE,
  once_key text NULL UNIQUE,
  -- 0-based index into definition.steps.
  cursor int NOT NULL,
  cursor_seq int NOT NULL,
  version int NOT NULL,
  status text NOT NULL CONSTRAINT runs_status_check CHECK (status IN ('active', 'ended', 'failed', 'cancelled')),
  end_reason text NULL CONSTRAINT runs_end_reason_check CHECK (end_reason IN ('completed', 'timed_out', 'invalid_exhausted', 'queue_full', 'window_guard', 'policy_migration', 'send_failed', 'window_closed', 'cancelled')),
  ended_at timestamptz NULL,
  context jsonb NOT NULL DEFAULT '{}',
  context_redacted_at timestamptz NULL,
  created_at timestamptz NOT NULL,
  -- A CHECK passes on NULL, so each terminal branch coalesces a NULL reason to false.
  CONSTRAINT runs_status_end_reason_check CHECK (
    CASE status
      WHEN 'active' THEN end_reason IS NULL
      WHEN 'ended' THEN COALESCE(end_reason IN ('completed', 'timed_out', 'invalid_exhausted', 'queue_full', 'window_guard', 'policy_migration'), false)
      WHEN 'failed' THEN COALESCE(end_reason IN ('send_failed', 'window_closed'), false)
      WHEN 'cancelled' THEN COALESCE(end_reason = 'cancelled', false)
      ELSE false
    END
  ),
  CONSTRAINT runs_ended_at_check CHECK ((ended_at IS NULL) = (status = 'active')),
  FOREIGN KEY (automation_id, automation_version_id) REFERENCES automation_versions (automation_id, id)
);

CREATE INDEX runs_active_version_idx ON runs (automation_version_id, created_at) WHERE status = 'active';
CREATE INDEX runs_account_page_idx ON runs (account_id, created_at, id);
CREATE INDEX runs_context_redact_idx ON runs (ended_at) WHERE context_redacted_at IS NULL AND ended_at IS NOT NULL;

CREATE TABLE step_executions (
  id uuid PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES runs (id),
  step_id text NOT NULL,
  cursor_seq int NOT NULL,
  send_key text NOT NULL,
  attempt int NOT NULL,
  channel text NOT NULL CONSTRAINT step_executions_channel_check CHECK (channel IN ('public_reply', 'private_reply', 'dm')),
  status text NOT NULL CONSTRAINT step_executions_status_check CHECK (status IN ('in_flight', 'succeeded', 'failed', 'unknown')),
  started_at timestamptz NOT NULL,
  finished_at timestamptz NULL,
  -- NULL when no send happened, such as a window-guard failure.
  rendered_text_hash text NULL,
  external_id text NULL,
  external_id_kind text NULL CONSTRAINT step_executions_external_id_kind_check CHECK (external_id_kind IN ('comment_id', 'mid')),
  recipient_igsid text NULL,
  error_class text NULL CONSTRAINT step_executions_error_class_check CHECK (error_class IN ('retryable', 'ambiguous', 'rate_limited', 'abuse_warning', 'window_closed', 'already_done', 'permanent', 'expired')),
  error_code text NULL
);

CREATE INDEX step_executions_send_key_idx ON step_executions (send_key, started_at);
CREATE INDEX step_executions_run_seq_idx ON step_executions (run_id, cursor_seq, started_at);

CREATE TABLE waits (
  id uuid PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES runs (id),
  step_id text NOT NULL,
  platform text NOT NULL,
  account_id text NOT NULL,
  contact_igsid text NOT NULL,
  prompt_kind text NOT NULL CONSTRAINT waits_prompt_kind_check CHECK (prompt_kind IN ('private_reply', 'dm')),
  status text NOT NULL CONSTRAINT waits_status_check CHECK (status IN ('queued', 'open', 'satisfied', 'timed_out', 'cancelled', 'expired')),
  queued_at timestamptz NULL,
  opened_at timestamptz NULL,
  prompt_sent_at timestamptz NULL,
  timeout_at timestamptz NULL,
  invalid_count int NOT NULL,
  end_reason text NULL CONSTRAINT waits_end_reason_check CHECK (end_reason IN ('answered', 'timed_out', 'invalid_exhausted', 'send_failed', 'window_closed', 'window_guard', 'queue_full', 'cancelled', 'policy_migration'))
);

-- At most one open wait per contact, so an inbound DM correlates to exactly one run.
CREATE UNIQUE INDEX waits_one_open_per_contact_key ON waits (platform, account_id, contact_igsid) WHERE status = 'open';
CREATE INDEX waits_queued_idx ON waits (platform, account_id, contact_igsid, queued_at) WHERE status = 'queued';
CREATE INDEX waits_run_id_idx ON waits (run_id);

CREATE TABLE contacts (
  id uuid PRIMARY KEY,
  platform text NOT NULL,
  account_id text NOT NULL,
  igsid text NOT NULL,
  last_inbound_at timestamptz NULL,
  UNIQUE (platform, account_id, igsid)
);

CREATE TABLE contact_aliases (
  id uuid PRIMARY KEY,
  platform text NOT NULL,
  account_id text NOT NULL,
  comment_author_id text NOT NULL,
  igsid text NOT NULL,
  UNIQUE (platform, account_id, comment_author_id)
);

CREATE TABLE outbound_echoes (
  id uuid PRIMARY KEY,
  mid text NOT NULL UNIQUE,
  account_id text NOT NULL,
  recipient_igsid text NOT NULL,
  text_hash text NOT NULL,
  sent_at timestamptz NOT NULL,
  claimed_by_step_execution_id uuid NULL UNIQUE
);

CREATE INDEX outbound_echoes_account_recipient_idx ON outbound_echoes (account_id, recipient_igsid, sent_at);
CREATE INDEX outbound_echoes_sent_at_idx ON outbound_echoes (sent_at);

CREATE TABLE jobs (
  id uuid PRIMARY KEY,
  kind text NOT NULL CONSTRAINT jobs_kind_check CHECK (kind IN ('process_inbox', 'wait_timeout', 'reroute_unmatched', 'execute_step', 'send_prompt', 'send_retry_prompt', 'cancel_runs', 'subscription_check', 'retention_sweep')),
  payload jsonb NOT NULL,
  payload_v int NOT NULL,
  account_id text NULL,
  first_released_at timestamptz NULL,
  priority int NOT NULL,
  run_at timestamptz NOT NULL,
  attempts int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL,
  status text NOT NULL CONSTRAINT jobs_status_check CHECK (status IN ('queued', 'running', 'done', 'dead')),
  lease_token uuid NULL,
  lease_until timestamptz NULL,
  dedupe_key text NULL UNIQUE,
  last_error text NULL,
  created_at timestamptz NOT NULL,
  finished_at timestamptz NULL,
  -- Claim skips send kinds of paused accounts, so a send job must name its account.
  CONSTRAINT jobs_send_kind_account_check CHECK (kind NOT IN ('execute_step', 'send_prompt', 'send_retry_prompt') OR account_id IS NOT NULL)
);

CREATE INDEX jobs_claim_idx ON jobs (priority, run_at) WHERE status = 'queued';
CREATE INDEX jobs_lease_idx ON jobs (lease_until) WHERE status = 'running';
CREATE INDEX jobs_account_id_idx ON jobs (account_id);
CREATE INDEX jobs_purge_idx ON jobs (finished_at) WHERE status IN ('done', 'dead');
CREATE INDEX jobs_subscription_health_idx ON jobs (account_id, finished_at) WHERE kind = 'subscription_check' AND status = 'done';
