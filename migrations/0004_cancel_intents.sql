-- Stop and drain all old producers before this migration; resume only intent-aware producers.
-- Old producers can otherwise enqueue unprotected jobs after the backfill.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM jobs WHERE kind = 'cancel_runs'
             AND status IN ('queued', 'running', 'dead') AND payload_v <> 1) THEN
    RAISE EXCEPTION 'unsupported legacy cancel_runs payload version';
  END IF;
  IF EXISTS (
    SELECT 1 FROM jobs
    WHERE kind = 'cancel_runs' AND status IN ('queued', 'running', 'dead')
      AND NOT COALESCE(
        jsonb_typeof(payload->'body') = 'object'
        AND (payload->'body') - 'automationVersionId'::text - 'requestId'::text - 'requestedAt'::text = '{}'::jsonb
        AND jsonb_typeof(payload #> '{body,automationVersionId}') = 'string'
        AND length(payload #>> '{body,automationVersionId}') > 0
        AND jsonb_typeof(payload #> '{body,requestId}') = 'string'
        AND length(payload #>> '{body,requestId}') > 0
        AND jsonb_typeof(payload #> '{body,requestedAt}') = 'string'
        AND payload #>> '{body,requestedAt}' ~ '^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]+)?Z$',
        false
      )
  ) THEN
    RAISE EXCEPTION 'invalid legacy cancel_runs body';
  END IF;
END $$;

CREATE TABLE cancellation_intents (
  automation_version_id uuid NOT NULL REFERENCES automation_versions (id),
  request_id text NOT NULL CHECK (request_id <> ''),
  requested_at timestamptz NOT NULL,
  PRIMARY KEY (automation_version_id, request_id)
);

CREATE INDEX cancellation_intents_version_cutoff_idx
  ON cancellation_intents (automation_version_id, requested_at);

-- Pending and dead jobs still protect their target runs until explicitly completed.
-- Invalid legacy payloads fail this migration rather than silently drop protection.
INSERT INTO cancellation_intents (automation_version_id, request_id, requested_at)
SELECT (payload #>> '{body,automationVersionId}')::uuid,
       payload #>> '{body,requestId}',
       regexp_replace(payload #>> '{body,requestedAt}', '(\.[0-9]{3})[0-9]+Z$', '\1Z')::timestamptz
FROM jobs
WHERE kind = 'cancel_runs' AND status IN ('queued', 'running', 'dead');
