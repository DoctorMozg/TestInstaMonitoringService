import { describe, expect, it } from 'vitest';
import { renderTemplate, templateVars } from './templates.ts';

const ADR_0007_ROW_12 =
  'ADR-0007 row 12: "Templates are `{{name}}` substitution only, no logic ... Values are inserted as plain text"';
const ADR_0003_ESCAPE = 'ADR-0003: "a literal `{{` is written `\\{{`"';

describe(`${ADR_0007_ROW_12}: renderTemplate`, () => {
  it('substitutes every occurrence', () => {
    expect(renderTemplate('Hi {{name}}, {{name}}! {{_x1}}', { name: 'Ann', _x1: 'ok' })).toBe(
      'Hi Ann, Ann! ok',
    );
  });

  it('inserts values as plain text, once', () => {
    // `$&` would expand under a replacement string; `{{b}}` must not be expanded a second time.
    expect(renderTemplate('{{a}}', { a: '$& {{b}} <b>' })).toBe('$& {{b}} <b>');
  });

  it('throws on a missing value, naming the variable', () => {
    expect(() => renderTemplate('Hi {{email}}', {})).toThrow(/"email"/);
  });

  it('does not resolve prototype keys', () => {
    expect(() => renderTemplate('{{constructor}}', {})).toThrow(/"constructor"/);
  });

  it('leaves text that is not a placeholder alone', () => {
    expect(renderTemplate('{{ name }} {{1x}} {{x', {})).toBe('{{ name }} {{1x}} {{x');
    expect(renderTemplate('C:\\path', {})).toBe('C:\\path');
  });
});

describe(`${ADR_0003_ESCAPE}: renderTemplate`, () => {
  it('\\{{ renders a literal {{', () => {
    expect(renderTemplate('\\{{name}} {{name}}', { name: 'Ann' })).toBe('{{name}} Ann');
    expect(renderTemplate('\\{{name}}', {})).toBe('{{name}}');
  });

  it('a doubled backslash still escapes the braces', () => {
    // Source text `\\{{x}}`: the second backslash escapes the braces, the first is copied as is.
    expect(renderTemplate('\\\\{{x}}', {})).toBe('\\{{x}}');
  });
});

describe(`${ADR_0007_ROW_12}: templateVars`, () => {
  it('lists unique names in order of first appearance', () => {
    expect(templateVars('{{b}} {{a}} {{b}}')).toEqual(['b', 'a']);
    expect(templateVars('plain')).toEqual([]);
  });
});

describe(`${ADR_0003_ESCAPE}: templateVars`, () => {
  it('excludes escaped placeholders', () => {
    expect(templateVars('\\{{skip}} {{keep}}')).toEqual(['keep']);
  });
});
