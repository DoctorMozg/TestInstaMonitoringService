ALTER TABLE jobs ADD COLUMN attempt_started boolean NOT NULL DEFAULT false;

-- Existing leases already consumed an attempt under the previous claiming protocol.
UPDATE jobs SET attempt_started = true WHERE status = 'running';
