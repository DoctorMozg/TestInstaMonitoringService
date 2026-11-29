import { describe, expect, it } from 'vitest';
import type { DefinitionV1 } from './definition.ts';
import { matchesKeyword } from './keyword-matcher.ts';
import type { CommentEvent } from './triggers.ts';
import { TRIGGERS, postScoped } from './triggers.ts';

const ADR_0003_KEYWORDS =
  'ADR-0003: "Keyword tests: case, accents, emoji, punctuation ("Pricing!", "PRICING", "pricing?"); Cyrillic whole word; no match inside a longer word ("pricings"); a Devanagari keyword followed by a combining vowel sign does not match as a whole word; a Han keyword matched as a substring"';
const ADR_0003_MATCHING =
  'ADR-0003: "Keywords are stored raw. At match time both the comment and each keyword are normalized with NFKC and lower-cased"';
const DESIGN_0001_U30 =
  'Design 0001 U30: "the production Node build has ICU, so NFKC `normalize` and `\\p{…}` work in the keyword matcher"';
const ADR_0003_TRIGGER_ENTRY =
  'ADR-0003: "A trigger entry is `{ schema, match(event, def), triggerKey(event), onceKey?(event, automationId) }`"';
const ADR_0003_DEDUPE_KEYS =
  'ADR-0003: "`trigger_key` NOT NULL UNIQUE, `ig:comment:<comment_id>`" and "`once_key` UNIQUE, `<automation_id>:ig:<post_id>:<trigger_author_id>`"';
const ADR_0003_SCOPE = 'ADR-0003: "the most specific scope wins (post-scoped over all-posts)"';

// Test inputs outside ASCII are \u escapes (emoji excepted), so look-alike and combining characters stay unambiguous.
const FULL_WIDTH_PRICING = '\uFF30\uFF32\uFF29\uFF23\uFF29\uFF2E\uFF27'; // full-width "PRICING"
const CYRILLIC_PRICE = '\u0446\u0435\u043D\u0430'; // "tsena" (price)
const DEVANAGARI_KAM = '\u0915\u092E'; // "kam" (less)
const DEVANAGARI_SIGN_II = '\u0940'; // combining vowel sign (matra) II
const THAI_PRICE = '\u0E23\u0E32\u0E04\u0E32'; // "raakhaa" (price)
const HAN_PRICE = '\u4EF7\u683C'; // "jiage" (price)

const COMMENT_TRIGGER = TRIGGERS['comment.keyword'];

const ALL_POSTS: DefinitionV1['trigger'] = {
  type: 'comment.keyword',
  posts: 'all',
  keywords: ['pricing'],
  match: 'word',
};

const EVENT: CommentEvent = {
  commentId: 'c1',
  parentCommentId: null,
  postId: 'p1',
  fromId: 'u1',
  text: 'What is the PRICING?',
  eventAt: new Date('2026-11-30T12:00:00.000Z'),
};

describe(`${ADR_0003_KEYWORDS}: matchesKeyword`, () => {
  it('case', () => {
    expect(matchesKeyword('PRICING', 'pricing')).toBe(true);
    expect(matchesKeyword('what is the pricing', 'Pricing')).toBe(true);
  });

  it.each(['Pricing!', 'pricing?', '(pricing)', 'pricing.'])(
    'punctuation: %j matches',
    (comment) => {
      expect(matchesKeyword(comment, 'pricing')).toBe(true);
    },
  );

  it('accents are kept, not stripped', () => {
    expect(matchesKeyword('Love the CAF\u00C9!', 'caf\u00E9')).toBe(true);
    expect(matchesKeyword('caf\u00E9', 'cafe')).toBe(false);
    // Decomposed e + U+0301 in the comment equals the precomposed keyword after NFKC.
    expect(matchesKeyword('cafe\u0301', 'caf\u00E9')).toBe(true);
    expect(matchesKeyword('caf\u00E9', 'caf')).toBe(false);
  });

  it('emoji', () => {
    expect(matchesKeyword('🔥pricing🔥', 'pricing')).toBe(true);
    expect(matchesKeyword('pricing😍', 'pricing')).toBe(true);
    expect(matchesKeyword('how much 💰?', '💰')).toBe(true);
  });

  it('Cyrillic whole word', () => {
    // "Kakaya TSENA?" (what price?) matches; "tsenami" holds the keyword inside a longer word.
    expect(
      matchesKeyword('\u041A\u0430\u043A\u0430\u044F \u0426\u0415\u041D\u0410?', CYRILLIC_PRICE),
    ).toBe(true);
    expect(matchesKeyword(`${CYRILLIC_PRICE}\u043C\u0438`, CYRILLIC_PRICE)).toBe(false);
  });

  it.each(['pricings', 'repricing', 'pricing2'])('no match inside a longer word: %j', (comment) => {
    expect(matchesKeyword(comment, 'pricing')).toBe(false);
  });

  it('Devanagari keyword followed by a combining vowel sign is not a whole word', () => {
    // "kamii" ends in the matra; in "kam kiimat" (less price) the keyword is its own word.
    expect(matchesKeyword(`${DEVANAGARI_KAM}${DEVANAGARI_SIGN_II}`, DEVANAGARI_KAM)).toBe(false);
    expect(matchesKeyword(`${DEVANAGARI_KAM} \u0915\u0940\u092E\u0924`, DEVANAGARI_KAM)).toBe(true);
  });

  it('Han keyword matched as a substring', () => {
    // "zhege jiage duoshao" (how much is this price) contains the keyword with no spaces around it.
    expect(matchesKeyword(`\u8FD9\u4E2A${HAN_PRICE}\u591A\u5C11`, HAN_PRICE)).toBe(true);
    // "zhege jia" holds only the first character of the keyword.
    expect(matchesKeyword('\u8FD9\u4E2A\u4EF7', HAN_PRICE)).toBe(false);
  });

  // Same-script letters on both sides, so the whole-word regex fails and only the substring fallback matches.
  it.each([
    { script: 'Han', comment: `\u8FD9\u4E2A${HAN_PRICE}\u591A\u5C11`, keyword: HAN_PRICE }, // "zhege jiage duoshao"
    {
      script: 'Hiragana',
      comment: '\u304A\u306D\u3060\u3093\u306F',
      keyword: '\u306D\u3060\u3093',
    }, // "onedan wa" / "nedan" (price)
    {
      script: 'Katakana',
      comment: '\u30C7\u30B8\u30BF\u30EB\u30AB\u30E1\u30E9\u30B1\u30FC\u30B9', // "dejitaru kamera keesu"
      keyword: '\u30AB\u30E1\u30E9', // "kamera" (camera)
    },
    {
      script: 'Thai',
      comment: `\u0E02\u0E2D${THAI_PRICE}\u0E2B\u0E19\u0E48\u0E2D\u0E22`, // "kho raakhaa noi"
      keyword: THAI_PRICE,
    },
    {
      script: 'Lao',
      comment: '\u0E82\u0ECD\u0EA5\u0EB2\u0E84\u0EB2\u0EC1\u0E94\u0EC8', // "kho laakhaa dae"
      keyword: '\u0EA5\u0EB2\u0E84\u0EB2', // "laakhaa" (price)
    },
    {
      script: 'Khmer',
      // "suor tamlai ponman"
      comment:
        '\u179F\u17BD\u179A\u178F\u1798\u17D2\u179B\u17C3\u1794\u17C9\u17BB\u1793\u17D2\u1798\u17B6\u1793',
      keyword: '\u178F\u1798\u17D2\u179B\u17C3', // "tamlai" (price)
    },
    {
      script: 'Myanmar',
      comment: '\u1012\u102E\u1008\u1031\u1038\u1018\u101A\u103A\u101C\u1031\u102C\u1000\u103A', // "di zay bal lauk"
      keyword: '\u1008\u1031\u1038', // "zay" (price)
    },
  ])('$script keyword inside a longer run matches as a substring', ({ comment, keyword }) => {
    expect(matchesKeyword(comment, keyword)).toBe(true);
  });
});

describe(`${ADR_0003_MATCHING}: matchesKeyword`, () => {
  it('full-width text is folded by NFKC', () => {
    expect(matchesKeyword(FULL_WIDTH_PRICING, 'pricing')).toBe(true);
  });

  it.each([
    { label: 'full-width keyword', comment: 'PRICING', keyword: FULL_WIDTH_PRICING },
    { label: 'decomposed keyword', comment: 'caf\u00E9', keyword: 'cafe\u0301' },
    { label: 'upper-case keyword', comment: 'what is the pricing', keyword: 'PRICING' },
  ])('the keyword is normalized too: $label', ({ comment, keyword }) => {
    expect(matchesKeyword(comment, keyword)).toBe(true);
  });

  it('Turkish dotted I is not folded', () => {
    expect(matchesKeyword('\u0130STANBUL', 'istanbul')).toBe(false);
  });

  it.each<[comment: string, keyword: string, expected: boolean]>([
    ['I love c++!', 'c++', true],
    ['only $5 today', '$5', true],
    ['axb', 'a.b', false],
    ['send e-mail', 'e-mail', true],
    ['pick a|b', 'a|b', true],
    ['a', 'a|b', false],
    ['f(x)', 'f(x)', true],
    ['fx', 'f(x)', false],
    ['tag [x]', '[x]', true],
    ['x', '[x]', false],
    ['path a\\b', 'a\\b', true],
    ['a b', 'a\\b', false],
    ['and/or', 'and/or', true],
  ])('regex syntax in a keyword is literal: %j in %j is %s', (comment, keyword, expected) => {
    expect(matchesKeyword(comment, keyword)).toBe(expected);
  });

  it('an empty keyword throws', () => {
    expect(() => matchesKeyword('x', '')).toThrow(/keyword must not be empty/);
  });
});

describe(`${DESIGN_0001_U30}: Node build premise`, () => {
  it('NFKC normalization and \\p{...} work on this Node build', () => {
    expect(FULL_WIDTH_PRICING.normalize('NFKC')).toBe('PRICING');
    expect('\uFB01'.normalize('NFKC')).toBe('fi'); // "fi" ligature
    expect(/\p{Script=Han}/u.test('\u4EF7')).toBe(true);
    expect(/^\p{M}$/u.test(DEVANAGARI_SIGN_II)).toBe(true);
    expect(/(?<![\p{L}])x/u.test(' x')).toBe(true);
  });
});

describe(`${ADR_0003_TRIGGER_ENTRY}: TRIGGERS['comment.keyword'].match`, () => {
  it('match applies the post scope', () => {
    expect(COMMENT_TRIGGER.match(EVENT, ALL_POSTS)).toBe(true);
    expect(COMMENT_TRIGGER.match(EVENT, { ...ALL_POSTS, posts: ['p0', 'p1'] })).toBe(true);
    expect(COMMENT_TRIGGER.match(EVENT, { ...ALL_POSTS, posts: ['p2'] })).toBe(false);
  });

  it('match needs any one keyword', () => {
    expect(COMMENT_TRIGGER.match(EVENT, { ...ALL_POSTS, keywords: ['cost', 'pricing'] })).toBe(
      true,
    );
    expect(COMMENT_TRIGGER.match({ ...EVENT, text: 'pricings please' }, ALL_POSTS)).toBe(false);
  });
});

describe(`${ADR_0003_DEDUPE_KEYS}: TRIGGERS['comment.keyword'] keys`, () => {
  it('triggerKey is ig:comment:<comment_id>', () => {
    expect(COMMENT_TRIGGER.triggerKey(EVENT)).toBe('ig:comment:c1');
    // A reply keys on its own comment id, not its parent's.
    expect(COMMENT_TRIGGER.triggerKey({ ...EVENT, parentCommentId: 'c0' })).toBe('ig:comment:c1');
  });

  it('onceKey uses the post and the comment author', () => {
    expect(COMMENT_TRIGGER.onceKey(EVENT, 'auto-1')).toBe('auto-1:ig:p1:u1');
  });

  it('empty ids throw instead of sharing a key', () => {
    expect(() => COMMENT_TRIGGER.triggerKey({ ...EVENT, commentId: '' })).toThrow(/commentId/);
    expect(() => COMMENT_TRIGGER.onceKey({ ...EVENT, fromId: '' }, 'a')).toThrow(/fromId/);
    expect(() => COMMENT_TRIGGER.onceKey({ ...EVENT, postId: '' }, 'a')).toThrow(/postId/);
    expect(() => COMMENT_TRIGGER.onceKey(EVENT, '')).toThrow(/automationId/);
  });
});

describe(`${ADR_0003_SCOPE}: postScoped`, () => {
  it('a post list is post-scoped, all posts is not', () => {
    expect(postScoped(ALL_POSTS)).toBe(false);
    expect(postScoped({ ...ALL_POSTS, posts: ['p1'] })).toBe(true);
  });
});
