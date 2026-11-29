import { db } from '#db/connection';
import { newId } from '#shared/ids';
import { ruleSchema } from './schema.ts';

export const parseRule = { db, newId, ruleSchema };
