import type { Clock } from '#clock/clock';
import { newId } from '#shared/ids';

export type Gateway = { send(text: string): string; clock: Clock };
export const gatewayId = newId;
