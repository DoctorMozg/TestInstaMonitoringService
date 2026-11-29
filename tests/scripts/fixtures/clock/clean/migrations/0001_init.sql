-- Timestamps are bound from the Clock, never set by now() in SQL.
CREATE TABLE jobs (
  id uuid PRIMARY KEY,
  status text NOT NULL DEFAULT 'pending',
  attempts int NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL,
  run_at timestamptz NOT NULL
);
