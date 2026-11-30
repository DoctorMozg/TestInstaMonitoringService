// Postgres text and jsonb reject \u0000, so it is removed from every string and key before storage.
export function stripNul<T>(value: T): { value: T; stripped: boolean } {
  let stripped = false;
  const clean = (s: string): string => {
    if (!s.includes('\u0000')) return s;
    stripped = true;
    return s.replaceAll('\u0000', '');
  };
  const walk = (v: unknown): unknown => {
    if (typeof v === 'string') return clean(v);
    if (Array.isArray(v)) return v.map(walk);
    if (isPlainObject(v)) {
      // fromEntries defines own properties, so a "__proto__" key stays data.
      // Keys that collide once stripped keep the later entry.
      return Object.fromEntries(Object.entries(v).map(([k, x]) => [clean(k), walk(x)]));
    }
    return v;
  };
  return { value: walk(value) as T, stripped };
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  if (v === null || typeof v !== 'object') return false;
  const proto: unknown = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}
