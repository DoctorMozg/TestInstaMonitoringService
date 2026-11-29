import { createHash } from 'node:crypto';

// ADR-0005 normalization, shared by the engine and routing so hashes agree across both.
export function normalizeText(s: string): string {
  return s.normalize('NFC').replace(/\s+/g, ' ').trim();
}

export function textHash(s: string): string {
  return createHash('sha256').update(normalizeText(s), 'utf8').digest('hex');
}
