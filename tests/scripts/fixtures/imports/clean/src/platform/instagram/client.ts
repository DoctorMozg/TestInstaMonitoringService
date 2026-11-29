import type { Gateway } from '#platform/port/gateway';
import { newId } from '#shared/ids';

export const instagramClient: Partial<Gateway> = { send: () => newId() };
