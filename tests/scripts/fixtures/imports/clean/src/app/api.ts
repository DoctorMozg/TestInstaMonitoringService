import { registerRoutes } from '#app/routes';
import { systemClock } from '#clock/clock';

export const api = registerRoutes(systemClock);
