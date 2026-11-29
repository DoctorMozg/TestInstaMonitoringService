import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Clock } from '#clock/clock';

export const newId = () => z.uuid().parse(randomUUID());
export type Stamp = { id: string; clock: Clock };
