import { parseRule } from '#automations/rule';
import type { Gateway } from '#platform/port/gateway';
import { openWait } from '#waits/wait';
import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';
import type { Clock } from '#clock/clock';

export const runStep = { parseRule, openWait, enqueue, db };
export type StepDeps = { gateway: Gateway; clock: Clock };
export const loadWaits = () => import('#waits/wait');
