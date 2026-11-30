import { withTx, type Db } from '#db/connection';
import { ingest, type IngestEvent } from '#jobs/ingest';

// One transaction under a statement timeout, so a stuck insert turns into a fast 5xx Meta redelivers (ADR-0004).
export async function ingestRequest(
  db: Db,
  events: IngestEvent[],
  statementTimeoutMs: number,
): Promise<{ inserted: number }> {
  return withTx(db, (tx) => ingest(tx, events), { statementTimeoutMs });
}
