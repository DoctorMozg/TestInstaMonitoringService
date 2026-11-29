import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';
import { newId } from '#shared/ids';
import type { Clock } from '#clock/clock';

export function acceptWebhook(clock: Clock) {
  return enqueue(db, newId(), clock.now());
}
