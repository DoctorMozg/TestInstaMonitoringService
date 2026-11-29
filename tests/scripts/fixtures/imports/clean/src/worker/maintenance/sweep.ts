import type { Gateway } from '#platform/port/gateway';
import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';
import type { Clock } from '#clock/clock';

export function sweep(gateway: Gateway, clock: Clock) {
  return { gateway, enqueue, db, at: clock.now() };
}
