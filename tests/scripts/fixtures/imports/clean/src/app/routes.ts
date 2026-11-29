import type { Clock } from '#clock/clock';
import { saveAutomation } from '#management/service';
import { acceptWebhook } from '#ingest/webhook';
import { newId } from '#shared/ids';

export function registerRoutes(clock: Clock) {
  return { saveAutomation, acceptWebhook, newId, clock };
}
