CREATE TABLE step_outcomes (
  run_id uuid NOT NULL REFERENCES runs (id),
  cursor_seq int NOT NULL CHECK (cursor_seq >= 0),
  step_id text NOT NULL CHECK (step_id <> ''),
  send_key text NOT NULL CHECK (send_key <> ''),
  status text NOT NULL CHECK (status IN ('unknown')),
  reason text NOT NULL CHECK (reason IN ('dead_reply_comment')),
  recorded_at timestamptz NOT NULL,
  PRIMARY KEY (run_id, cursor_seq)
);
