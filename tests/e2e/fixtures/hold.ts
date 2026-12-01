import { fileURLToPath } from 'node:url';

export const HOLD_SCRIPT = fileURLToPath(import.meta.url);
if (import.meta.main) setTimeout(() => {}, 1200);
