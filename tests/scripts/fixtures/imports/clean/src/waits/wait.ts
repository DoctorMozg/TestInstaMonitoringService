// A comment naming import '#automations/rule' must not count as an import.
import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';
import { newId } from '#shared/ids';
import type { Clock } from '#clock/clock';

const hint = "import('#routing/router') is forbidden here";
const doc = `export * from '#engine/step'`;
const here = import.meta.url;

export const openWait = { enqueue, db, newId, hint, doc, here };
export function deadline(clock: Clock) {
  return clock.now();
}
