import { parseRule } from '#automations/rule';
import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';
import { newId } from '#shared/ids';

export const saveAutomation = { parseRule, enqueue, db, newId };
