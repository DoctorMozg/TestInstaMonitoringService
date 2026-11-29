import { describe, expect, it } from 'vitest';
import { normalizeText, textHash } from './text.ts';

const ADR_0005 = 'ADR-0005: "Unicode NFC, trim, runs of whitespace collapsed to one space"';

const HELLO_WORLD_SHA256 = 'b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9';
const NFD_CAFE = 'cafe\u0301';
const NFC_CAFE = 'caf\u00e9';

describe(`${ADR_0005}: normalizeText`, () => {
  it('composes to NFC', () => {
    // Guards against an editor normalizing the source, which would make the test vacuous.
    expect(NFD_CAFE).not.toBe(NFC_CAFE);
    expect(normalizeText(NFD_CAFE)).toBe(NFC_CAFE);
  });

  it('trims and collapses whitespace runs', () => {
    expect(normalizeText('  hello \t\n  world  ')).toBe('hello world');
  });

  it('treats non-breaking and other Unicode spaces as whitespace', () => {
    expect(normalizeText('a\u00a0\u2003b\u3000')).toBe('a b');
  });

  it('leaves an all-whitespace string empty', () => {
    expect(normalizeText(' \n\t ')).toBe('');
  });
});

describe(`${ADR_0005}: textHash`, () => {
  it('NFC and NFD input hash equal', () => {
    expect(textHash(NFD_CAFE)).toBe(textHash(NFC_CAFE));
  });

  it('hashes the normalized text as sha256 hex', () => {
    const hash = textHash('  hello\n\tworld ');
    expect(hash).toMatch(/^[0-9a-f]{64}$/);
    expect(hash).toBe(HELLO_WORLD_SHA256);
  });

  it('different text hashes differ', () => {
    expect(textHash('hello world')).not.toBe(textHash('hello  worlds'));
  });
});
