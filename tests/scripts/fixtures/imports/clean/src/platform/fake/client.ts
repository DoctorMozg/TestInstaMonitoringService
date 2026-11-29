import type { Gateway } from '../port/gateway.ts';
import { gatewayId } from '#platform/port/gateway';

export const fakeClient: Partial<Gateway> = { send: () => gatewayId() };
