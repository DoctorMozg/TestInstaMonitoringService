// Test-only reader and evaluator for ops/prometheus/alerts.rules.yml (no YAML package, no promtool).
// It knows only the file's layout and the expression shapes the alert tests replay; anything else throws.

export type Labels = Record<string, string>;
export interface Series {
  labels: Labels;
  samples: Array<[t: number, v: number]>;
}
export type SeriesStore = Map<string, Series[]>;
export interface AlertRule {
  alert: string;
  expr: string;
  for: string;
  labels: Labels;
  annotations: Labels;
}
export type AlertState = 'inactive' | 'pending' | 'firing';

interface Draft {
  alert: string;
  expr?: string;
  for?: string;
  labels: Labels;
  annotations: Labels;
}

const LINE = /^( *)(- )?([A-Za-z_]\w*):(?: (.*))?$/;
const UNSUPPORTED_START = new Set(['"', '{', '[', '|', '>', '&', '*', '!', '%', '@', '`']);

function scalar(raw: string, n: number): string {
  const v = raw.trim();
  const fail = (): Error =>
    new Error(`alerts.rules.yml line ${String(n)}: unsupported scalar "${v}"`);
  if (v.startsWith("'")) {
    const m = /^'((?:[^']|'')*)'(.*)$/.exec(v);
    if (!m || m[2] !== '') throw fail();
    return (m[1] ?? '').replaceAll("''", "'");
  }
  if (UNSUPPORTED_START.has(v.charAt(0))) throw fail();
  return v;
}

export function parseRules(text: string): AlertRule[] {
  const drafts: Draft[] = [];
  let inGroups = false;
  let inGroup = false;
  let inRules = false;
  let current: Draft | undefined;
  let map: Labels | undefined;

  for (const [i, line] of text.split('\n').entries()) {
    const n = i + 1;
    const trimmed = line.trim();
    if (trimmed === '' || trimmed.startsWith('#')) continue;
    const fail = (): Error =>
      new Error(`alerts.rules.yml line ${String(n)}: cannot place "${line}"`);
    const m = LINE.exec(line);
    if (!m) throw fail();
    const [, spaces = '', dash, key = '', raw = ''] = m;
    // slot is indent width, an optional dash and the key, e.g. "6- alert"; each one has a fixed place.
    const slot = `${String(spaces.length)}${dash ? '-' : ''} ${key}`;
    const empty = raw.trim() === '';

    if (slot === '0 groups' && empty) {
      inGroups = true;
    } else if (slot === '2- name' && !empty && inGroups) {
      scalar(raw, n);
      inGroup = true;
      inRules = false;
      current = undefined;
      map = undefined;
    } else if (slot === '4 rules' && empty && inGroup && !inRules) {
      inRules = true;
    } else if (slot === '6- alert' && !empty && inRules) {
      current = { alert: scalar(raw, n), labels: {}, annotations: {} };
      drafts.push(current);
      map = undefined;
    } else if ((slot === '8 expr' || slot === '8 for') && !empty && current) {
      if (key === 'expr') current.expr = scalar(raw, n);
      else current.for = scalar(raw, n);
      map = undefined;
    } else if ((slot === '8 labels' || slot === '8 annotations') && empty && current) {
      map = key === 'labels' ? current.labels : current.annotations;
    } else if (slot.startsWith('10 ') && !empty && map) {
      map[key] = scalar(raw, n);
    } else {
      throw fail();
    }
  }

  return drafts.map((d) => {
    if (d.expr === undefined) throw new Error(`rule ${d.alert} has no expr`);
    if (d.for === undefined) throw new Error(`rule ${d.alert} has no for`);
    return { ...d, expr: d.expr, for: d.for };
  });
}

function parseDuration(s: string): number {
  const m = /^(\d+)([smh])$/.exec(s);
  if (!m) throw new Error(`invalid duration "${s}"`);
  const unit = m[2] === 'h' ? 3600 : m[2] === 'm' ? 60 : 1;
  return Number(m[1]) * unit;
}

interface Selector {
  name: string;
  match: (labels: Labels) => boolean;
}

function parseSelector(name: string, body: string | undefined): Selector {
  const matchers: Array<(labels: Labels) => boolean> = [];
  const re = /\s*(\w+)\s*(=~|!~|!=|=)\s*"([^"]*)"\s*(?:,|$)/y;
  let pos = 0;
  while (body !== undefined && pos < body.length) {
    re.lastIndex = pos;
    const m = re.exec(body);
    if (!m) throw new Error(`unsupported matchers "${body}"`);
    pos = re.lastIndex;
    const [, label = '', op, value = ''] = m;
    if (op === '=' || op === '!=') {
      matchers.push((l) => ((l[label] ?? '') === value) === (op === '='));
      continue;
    }
    // PromQL regex matchers are fully anchored.
    const rx = new RegExp(`^(?:${value})$`);
    matchers.push((l) => rx.test(l[label] ?? '') === (op === '=~'));
  }
  return { name, match: (l) => matchers.every((f) => f(l)) };
}

// Prometheus default lookback delta: an instant query sees the newest sample from the last 5 min.
const LOOKBACK = 300;

function instant(
  sel: Selector,
  store: SeriesStore,
  t: number,
): Array<{ labels: Labels; value: number }> {
  const out: Array<{ labels: Labels; value: number }> = [];
  for (const s of store.get(sel.name) ?? []) {
    if (!sel.match(s.labels)) continue;
    const last = s.samples.findLast(([ts]) => ts > t - LOOKBACK && ts <= t);
    if (last) out.push({ labels: s.labels, value: last[1] });
  }
  return out;
}

function window(
  sel: Selector,
  w: number,
  store: SeriesStore,
  t: number,
): Array<{ labels: Labels; values: number[] }> {
  return (store.get(sel.name) ?? [])
    .filter((s) => sel.match(s.labels))
    .map((s) => ({
      labels: s.labels,
      values: s.samples.filter(([ts]) => ts > t - w && ts <= t).map(([, v]) => v),
    }));
}

function fingerprint(labels: Labels): string {
  return JSON.stringify(Object.entries(labels).toSorted(([a], [b]) => a.localeCompare(b)));
}

const SEL = String.raw`([a-zA-Z_:][\w:]*)(?:\{([^}]*)\})?`;
const NUM = String.raw`(\d+(?:\.\d+)?)`;
const UNLESS = ' unless on() ';
const UNLESS_RHS = new RegExp(String.raw`^\(${SEL} == ${NUM}\)$`);
const AGE = new RegExp(String.raw`^time\(\) - max(?: by \((\w+)\) )?\(${SEL}\) > ${NUM}$`);
const INCREASE = new RegExp(String.raw`^increase\(${SEL}\[(\d+[smh])\]\) > ${NUM}$`);
const ABSENT = new RegExp(String.raw`^absent\(${SEL} == ${NUM}\)$`);
const RATE_FLOOR = new RegExp(
  String.raw`^\(sum\(rate\(${SEL}\[(\d+[smh])\]\)\) or vector\(0\)\) < ${NUM}$`,
);

// Fewer than 2 samples give no increase, as PromQL drops such series.
function counterIncrease(values: number[]): number | undefined {
  const [first, ...rest] = values;
  if (first === undefined || rest.length === 0) return undefined;
  let prev = first;
  let delta = 0;
  // A drop is a counter reset: the restarted process counted from 0 up to cur.
  for (const cur of rest) {
    delta += cur >= prev ? cur - prev : cur;
    prev = cur;
  }
  return delta;
}

export function evaluate(expr: string, store: SeriesStore, t: number): Labels[] {
  const unsupported = (): Error => new Error(`rule-eval: unsupported expression: ${expr}`);
  const at = expr.indexOf(UNLESS);
  if (at !== -1) {
    const rhs = UNLESS_RHS.exec(expr.slice(at + UNLESS.length));
    if (!rhs) throw unsupported();
    const [, name = '', body, n] = rhs;
    // on() matches on no labels, so any RHS element drops every LHS element.
    const hit = instant(parseSelector(name, body), store, t).some((s) => s.value === Number(n));
    return hit ? [] : evaluate(expr.slice(0, at), store, t);
  }

  const age = AGE.exec(expr);
  if (age) {
    const [, by, name = '', body, n] = age;
    const newest = new Map<string, number>();
    for (const s of instant(parseSelector(name, body), store, t)) {
      const key = by === undefined ? '' : (s.labels[by] ?? '');
      newest.set(key, Math.max(newest.get(key) ?? -Infinity, s.value));
    }
    return [...newest]
      .filter(([, v]) => t - v > Number(n))
      .map(([key]): Labels => (by === undefined ? {} : { [by]: key }));
  }

  const inc = INCREASE.exec(expr);
  if (inc) {
    const [, name = '', body, w = '', n] = inc;
    return window(parseSelector(name, body), parseDuration(w), store, t)
      .filter(({ values }) => (counterIncrease(values) ?? -Infinity) > Number(n))
      .map((s) => s.labels);
  }

  const floor = RATE_FLOOR.exec(expr);
  if (floor) {
    const [, name = '', body, w = '', n] = floor;
    const ws = parseDuration(w);
    // Unlike Prometheus, no extrapolation to the window edges, so tests keep rates far from the floor.
    let total = 0;
    for (const { values } of window(parseSelector(name, body), ws, store, t)) {
      const increase = counterIncrease(values);
      if (increase !== undefined) total += increase / ws;
    }
    // or vector(0): an empty sum counts as 0.
    return total < Number(n) ? [{}] : [];
  }

  const abs = ABSENT.exec(expr);
  if (abs) {
    const [, name = '', body, n] = abs;
    const hit = instant(parseSelector(name, body), store, t).some((s) => s.value === Number(n));
    return hit ? [] : [{}];
  }

  throw unsupported();
}

export function runAlert(
  rule: AlertRule,
  store: SeriesStore,
  range: { start: number; end: number; step: number },
): Array<{ t: number; state: AlertState }> {
  const { start, end, step } = range;
  if (!(step > 0) || start > end) {
    throw new RangeError(
      `runAlert: invalid range start=${String(start)} end=${String(end)} step=${String(step)}`,
    );
  }
  const forS = parseDuration(rule.for);
  const activeAt = new Map<string, number>();
  const out: Array<{ t: number; state: AlertState }> = [];
  for (let t = start; t <= end; t += step) {
    const keys = new Set(evaluate(rule.expr, store, t).map(fingerprint));
    for (const k of activeAt.keys()) if (!keys.has(k)) activeAt.delete(k);
    for (const k of keys) if (!activeAt.has(k)) activeAt.set(k, t);
    const since = [...activeAt.values()];
    const firing = since.some((a) => t - a >= forS);
    out.push({ t, state: firing ? 'firing' : since.length > 0 ? 'pending' : 'inactive' });
  }
  return out;
}

const EXPOSITION = /^([a-zA-Z_:][\w:]*)(?:\{(.*)\})? (\S+)$/;
const LABEL_PAIR = /(\w+)="((?:[^"\\]|\\.)*)"/g;

// Case-insensitive because prom-client writes NaN as "Nan".
function expositionValue(v: string): number {
  const special = v.toLowerCase();
  if (special === 'nan') return Number.NaN;
  if (special === '+inf') return Infinity;
  if (special === '-inf') return -Infinity;
  const n = Number(v);
  if (Number.isNaN(n)) throw new Error(`unparseable exposition value "${v}"`);
  return n;
}

export function ingestExposition(
  store: SeriesStore,
  text: string,
  t: number,
  target: Labels,
): void {
  for (const line of text.split('\n')) {
    if (line.trim() === '' || line.startsWith('#')) continue;
    const m = EXPOSITION.exec(line);
    if (!m) throw new Error(`unparseable exposition line "${line}"`);
    const [, name = '', body = '', raw = ''] = m;
    const v = expositionValue(raw);
    const labels: Labels = {};
    for (const [, k = '', val = ''] of body.matchAll(LABEL_PAIR)) labels[k] = val;
    // Scrape target labels win on conflict.
    Object.assign(labels, target);
    const list = store.get(name) ?? [];
    store.set(name, list);
    const key = fingerprint(labels);
    const series = list.find((s) => fingerprint(s.labels) === key);
    if (series) series.samples.push([t, v]);
    else list.push({ labels, samples: [[t, v]] });
  }
}
