// ADR-0007 row 12: {{name}} substitution only; ADR-0003's \{{ writes a literal {{.

export const TEMPLATE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;

// The escape alternative comes first so `\{{x}}` is consumed before the placeholder can match at the next index.
const TOKEN = /\\\{\{|\{\{([A-Za-z_][A-Za-z0-9_]*)\}\}/g;

export function templateVars(text: string): string[] {
  const names = new Set<string>();
  for (const match of text.matchAll(TOKEN)) {
    const name = match[1];
    if (name !== undefined) names.add(name);
  }
  return [...names];
}

// A replacer callback keeps `$&` in values literal, and one pass never re-expands `{{x}}` inside a value.
// Errors name the variable only: collected values are personal data.
export function renderTemplate(text: string, values: Record<string, string>): string {
  return text.replace(TOKEN, (_match, name: string | undefined) => {
    if (name === undefined) return '{{';
    // Object.hasOwn stops `{{constructor}}` resolving to Object.prototype.constructor.
    const value = Object.hasOwn(values, name) ? values[name] : undefined;
    if (value === undefined) throw new Error(`no value for template variable "${name}"`);
    return value;
  });
}
