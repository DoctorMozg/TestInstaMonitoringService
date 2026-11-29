import type { Clock } from './clock.ts';

export const elapsed = (clock: Clock, since: Date) => clock.now().getTime() - since.getTime();
