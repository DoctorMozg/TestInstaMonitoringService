-- Stop and drain old run creators and cancellation producers before migration.
-- Resolve every queued, running, or dead cancellation intent before retrying: its
-- historical transaction order cannot be reconstructed from a timestamp.
LOCK TABLE cancellation_intents IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM cancellation_intents) THEN
    RAISE EXCEPTION 'resolve pending cancellation intents before migrating run order';
  END IF;
END $$;
ALTER TABLE runs ADD COLUMN creation_seq bigint GENERATED ALWAYS AS IDENTITY;
CREATE UNIQUE INDEX runs_creation_seq_idx ON runs (creation_seq);
CREATE INDEX runs_active_version_creation_seq_idx
  ON runs (automation_version_id, creation_seq) WHERE status = 'active';
ALTER TABLE cancellation_intents ADD COLUMN cutoff_seq bigint NOT NULL;
