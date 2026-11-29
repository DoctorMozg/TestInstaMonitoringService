// These scripts put no spaces between words, so ADR-0003 falls back to a substring match.
const UNSPACED_SCRIPT =
  /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Thai}\p{Script=Lao}\p{Script=Khmer}\p{Script=Myanmar}]/u;

// `-` stays unescaped because `\-` outside a character class is a syntax error under the `u` flag.
const REGEX_SYNTAX = /[\\^$.*+?()[\]{}|/]/g;

function escapeRegex(text: string): string {
  return text.replace(REGEX_SYNTAX, '\\$&');
}

// Locale-free lower-casing, so the Turkish dotted I is not folded (ADR-0003 accepts this).
export function normalizeForMatching(text: string): string {
  return text.normalize('NFKC').toLowerCase();
}

export function matchesKeyword(commentText: string, keyword: string): boolean {
  // An empty pattern would match almost every comment.
  if (keyword.length === 0) throw new Error('keyword must not be empty');
  const kw = normalizeForMatching(keyword);
  const text = normalizeForMatching(commentText);
  if (UNSPACED_SCRIPT.test(kw)) return text.includes(kw);
  // \p{M} keeps a combining mark such as a Devanagari matra from counting as a word boundary.
  return new RegExp(
    `(?<![\\p{L}\\p{M}\\p{N}])${escapeRegex(kw)}(?![\\p{L}\\p{M}\\p{N}])`,
    'u',
  ).test(text);
}
