// The parts of the portal monitoring backend that do no I/O: routing as Go's
// ServeMux does it, reading the measurement API's time series, shaping the
// portal's power figures, and marking each reading served once.

export const ROUTE = '/api/portal/monitoring/{systemId}/power';
export const UPSTREAM_LIMIT = 8 << 20;

// Strings below are byte strings (one char per byte, as Go strings are)
// until they are turned into text.

const HEX = '0123456789ABCDEF';
const isHex = (c: string) => /^[0-9A-Fa-f]$/.test(c);

function isUnreserved(c: number): boolean {
  return (c >= 0x61 && c <= 0x7a) || (c >= 0x41 && c <= 0x5a) || (c >= 0x30 && c <= 0x39) || c === 0x2d || c === 0x5f || c === 0x2e || c === 0x7e;
}

// Go's shouldEscape for a path.
function shouldEscapePath(c: number): boolean {
  if (isUnreserved(c)) return false;
  return !'$&+,/:;=@'.includes(String.fromCharCode(c));
}

function validEncodedPath(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    if ("!$&'()*+,;=:@[]%".includes(s[i])) continue;
    if (shouldEscapePath(s.charCodeAt(i))) return false;
  }
  return true;
}

/** Undoes %XX escapes; null when one is malformed. "+" stays "+". */
export function unescapeBytes(s: string, plusIsSpace = false): string | null {
  let out = '';
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === '%') {
      if (i + 2 >= s.length || !isHex(s[i + 1]) || !isHex(s[i + 2])) return null;
      out += String.fromCharCode(parseInt(s.slice(i + 1, i + 3), 16));
      i += 2;
    } else if (c === '+' && plusIsSpace) out += ' ';
    else out += c;
  }
  return out;
}

function escapePath(s: string): string {
  let out = '';
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    out += shouldEscapePath(c) ? `%${HEX[c >> 4]}${HEX[c & 15]}` : s[i];
  }
  return out;
}

/** The request path as Go's URL.EscapedPath gives it, or null if it is not one. */
export function escapedPath(raw: string): string | null {
  const path = unescapeBytes(raw);
  if (path === null) return null;
  if (escapePath(path) === raw || validEncodedPath(raw)) return raw;
  return escapePath(path);
}

/** Go's path.Clean. */
export function cleanSlashes(p: string): string {
  if (p === '') return '.';
  const rooted = p[0] === '/';
  const out: string[] = [];
  for (const seg of p.split('/')) {
    if (seg === '' || seg === '.') continue;
    if (seg === '..') {
      if (out.length > 0 && out[out.length - 1] !== '..') out.pop();
      else if (!rooted) out.push('..');
    } else out.push(seg);
  }
  const joined = out.join('/');
  if (rooted) return '/' + joined;
  return joined === '' ? '.' : joined;
}

/** Go's ServeMux cleanPath: path.Clean that keeps a trailing slash. */
export function cleanPath(p: string): string {
  if (p === '') return '/';
  if (p[0] !== '/') p = '/' + p;
  let np = cleanSlashes(p);
  if (p.endsWith('/') && np !== '/') np += '/';
  return np;
}

export type Route =
  | { kind: 'power'; systemId: string; rawQuery: string }
  | { kind: 'redirect'; location: string }
  | { kind: 'not-allowed' }
  | { kind: 'not-found' }
  | { kind: 'bad-request' };

const PATTERN = ROUTE.slice(1).split('/');

/**
 * Routes one request the way the Go stand-in's ServeMux does: unclean paths
 * are redirected, the one pattern answers GET and HEAD, another method gets
 * 405, anything else 404. target is the request target as received.
 */
export function route(method: string, target: string): Route {
  // An absolute-form target (http://host/path) routes by its path.
  const abs = /^[A-Za-z][A-Za-z0-9+.-]*:\/\/[^/?]*/.exec(target);
  if (abs) target = target.slice(abs[0].length);
  const q = target.indexOf('?');
  const rawPath = q < 0 ? target : target.slice(0, q);
  const rawQuery = q < 0 ? '' : target.slice(q + 1);
  if (!rawPath.startsWith('/') && !(abs && rawPath === '')) return { kind: 'bad-request' };
  const escaped = escapedPath(rawPath);
  if (escaped === null) return { kind: 'bad-request' };
  const path = cleanPath(escaped);
  if (path !== escaped) {
    return { kind: 'redirect', location: redirectLocation(path, rawQuery) };
  }
  const segs = path.slice(1).split('/');
  if (segs.length !== PATTERN.length) return { kind: 'not-found' };
  let systemId = '';
  for (let i = 0; i < segs.length; i++) {
    const seg = unescapeBytes(segs[i]) ?? segs[i];
    if (PATTERN[i] === '{systemId}') {
      if (seg === '') return { kind: 'not-found' };
      systemId = seg;
    } else if (seg !== PATTERN[i]) return { kind: 'not-found' };
  }
  if (method !== 'GET' && method !== 'HEAD') return { kind: 'not-allowed' };
  return { kind: 'power', systemId, rawQuery };
}

function redirectLocation(path: string, rawQuery: string): string {
  let url = rawQuery === '' ? path : `${path}?${rawQuery}`;
  // http.Redirect cleans the path again and escapes what is not ASCII.
  const i = url.indexOf('?');
  let p = i < 0 ? url : url.slice(0, i);
  const query = i < 0 ? '' : url.slice(i);
  const trailing = p.endsWith('/');
  p = cleanSlashes(p);
  if (trailing && !p.endsWith('/')) p += '/';
  url = p + query;
  let out = '';
  for (let j = 0; j < url.length; j++) {
    const c = url.charCodeAt(j);
    out += c >= 0x80 ? `%${HEX[c >> 4]}${HEX[c & 15]}` : url[j];
  }
  return out;
}

/** The redirect body Go's http.Redirect writes for a GET. */
export function redirectBody(location: string): string {
  const html = location.replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&#34;', "'": '&#39;' })[c]!);
  return `<a href="${html}">Temporary Redirect</a>.\n\n`;
}

/** The first value of a query parameter, as Go's URL.Query().Get finds it. */
export function queryGet(rawQuery: string, key: string): string {
  for (const pair of rawQuery.split('&')) {
    if (pair === '' || pair.includes(';')) continue;
    const eq = pair.indexOf('=');
    const k = unescapeBytes(eq < 0 ? pair : pair.slice(0, eq), true);
    const v = unescapeBytes(eq < 0 ? '' : pair.slice(eq + 1), true);
    if (k === null || v === null) continue;
    if (k === key) return v;
  }
  return '';
}

export type Upstream = { url: string } | { error: 'unavailable' | 'error' };

/**
 * The measurement API URL the Go stand-in asks, from byte strings. URLs Go's
 * client refuses to send come back as the error the stand-in answers with.
 */
export function upstreamURL(api: string, systemId: string, minutes: string): Upstream {
  const url = `${api}/v1/systems/${systemId}/measurements/raw?minutes=${minutes}`;
  if (/[\x00-\x1f\x7f]/.test(url)) return { error: 'unavailable' };
  const hash = url.indexOf('#');
  const beforeFragment = hash < 0 ? url : url.slice(0, hash);
  const q = beforeFragment.indexOf('?');
  const path = q < 0 ? beforeFragment : beforeFragment.slice(0, q);
  if (unescapeBytes(path) === null) return { error: 'unavailable' };
  // Go sends a space in the query as it is, and the measurement API answers 400.
  if (q >= 0 && beforeFragment.slice(q).includes(' ')) return { error: 'error' };
  // fetch wants text: non-ASCII bytes go out percent-escaped, as Go sends them.
  let out = '';
  for (let i = 0; i < url.length; i++) {
    const c = url.charCodeAt(i);
    out += c >= 0x80 ? `%${HEX[c >> 4]}${HEX[c & 15]}` : url[i];
  }
  return { url: out };
}

// Reading the measurement API's answer.

export interface Point {
  ns: bigint; // the reading's time, nanoseconds since the Unix epoch
  time: string; // as the stand-in writes it back
  consumption: number;
  generation: number;
  battery: number;
}

const ZERO_TIME = { ns: -62_135_596_800n * 1_000_000_000n, time: '0001-01-01T00:00:00Z' };
const RFC3339 = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:(Z)|([+-])(\d{2}):(\d{2}))$/;

function daysIn(month: number, year: number): number {
  if (month === 2) return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
  return [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1];
}

/**
 * Reads a time as Go's time.Time JSON decoding does (strict RFC 3339), and
 * gives it back as Go encodes it: same wall clock and offset, at most nine
 * fraction digits with trailing zeros dropped, "Z" for a zero offset.
 */
export function parseTime(s: string): { ns: bigint; time: string } | null {
  const m = RFC3339.exec(s);
  if (!m) return null;
  const [year, month, day, hour, min, sec] = m.slice(1, 7).map(Number);
  if (month < 1 || month > 12 || day < 1 || day > daysIn(month, year) || hour > 23 || min > 59 || sec > 59) return null;
  let offset = 0;
  if (m[8] !== 'Z') {
    const oh = Number(m[10]);
    const om = Number(m[11]);
    if (oh > 23 || om > 59) return null;
    offset = (oh * 60 + om) * 60 * (m[9] === '-' ? -1 : 1);
  }
  const frac = (m[7] ?? '').slice(0, 9).padEnd(9, '0');
  const d = new Date(0);
  d.setUTCFullYear(year, month - 1, day);
  d.setUTCHours(hour, min, sec, 0);
  const ns = (BigInt(d.getTime()) / 1000n - BigInt(offset)) * 1_000_000_000n + BigInt(frac);
  const shown = frac.replace(/0+$/, '');
  const zone = offset === 0 ? 'Z' : `${m[9]}${m[10]}:${m[11]}`;
  return { ns, time: `${s.slice(0, 19)}${shown === '' ? '' : '.' + shown}${zone}` };
}

// Go matches JSON keys to struct fields exactly, or else case-insensitively.
function fold(key: string): string {
  let out = '';
  for (const c of key) out += c === 'ſ' ? 's' : c === 'K' ? 'k' : c >= 'A' && c <= 'Z' ? c.toLowerCase() : c;
  return out;
}

function fields(obj: Record<string, unknown>, names: string[]): Map<string, unknown[]> {
  const byFold = new Map(names.map((n) => [fold(n), n]));
  const found = new Map<string, unknown[]>();
  for (const [k, v] of Object.entries(obj)) {
    const name = names.includes(k) ? k : byFold.get(fold(k));
    if (name === undefined) continue;
    found.set(name, [...(found.get(name) ?? []), v]);
  }
  return found;
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

class Mismatch extends Error {}

function float(values: unknown[] | undefined, start: number): number {
  let x = start;
  for (const v of values ?? []) {
    if (v === null) continue;
    if (typeof v !== 'number' || !Number.isFinite(v)) throw new Mismatch();
    x = v;
  }
  return x;
}

/**
 * Reads the measurement API's time series as the Go stand-in decodes it into
 * its struct. Returns null where Go's json.Unmarshal fails.
 */
export function readPoints(body: string): Point[] | null {
  let doc: unknown;
  try {
    doc = JSON.parse(body);
  } catch {
    return null;
  }
  if (doc === null) return [];
  if (!Array.isArray(doc)) return null;
  try {
    return doc.map((item): Point => {
      const p: Point = { ...ZERO_TIME, consumption: 0, generation: 0, battery: 0 };
      if (item === null) return p;
      if (!isObject(item)) throw new Mismatch();
      const top = fields(item, ['time', 'data']);
      for (const t of top.get('time') ?? []) {
        if (t === null) continue;
        const parsed = typeof t === 'string' ? parseTime(t) : null;
        if (parsed === null) throw new Mismatch();
        Object.assign(p, parsed);
      }
      for (const data of top.get('data') ?? []) {
        if (data === null) continue;
        if (!isObject(data)) throw new Mismatch();
        const f = fields(data, ['house_kwh', 'pv_kwh', 'soc_percent']);
        p.consumption = float(f.get('house_kwh'), p.consumption);
        p.generation = float(f.get('pv_kwh'), p.generation);
        p.battery = float(f.get('soc_percent'), p.battery);
      }
      return p;
    });
  } catch (err) {
    if (err instanceof Mismatch) return null;
    throw err;
  }
}

// Go writes -0 as "-0"; otherwise its float format matches JSON.stringify.
const num = (x: number) => (Object.is(x, -0) ? '-0' : JSON.stringify(x));

/** One reading of the portal's answer, as it is served. */
export function pointJSON(p: Point): string {
  return `{"time":${JSON.stringify(p.time)},"consumptionKwh":${num(p.consumption)},"generationKwh":${num(p.generation)},"batteryPercent":${num(p.battery)}}`;
}

/** The portal's answer, byte for byte as the Go stand-in's json.Encoder writes it. */
export function powerJSON(points: Point[]): string {
  return `[${points.map(pointJSON).join(',')}]\n`;
}

// Marking.

export interface AliasHook {
  markTimeAlias(op: 'serve', aliasKind: string, aliasValue: string, messageType: string, at: bigint, payload?: () => string): boolean;
}

const SEEN_LIMIT = 200_000;

/**
 * Marks readings served, each one once. A reading whose alias Hopwake does
 * not know yet is not remembered, so the next request tries it again.
 * payload builds what was served for the reading; the hook calls it only
 * while someone watches the device in Hopwake.
 */
export class Served {
  private readonly hook: AliasHook | null;
  private seen = new Set<string>();

  constructor(hook: AliasHook | null) {
    this.hook = hook;
  }

  markAlias(kind: string, value: string, messageType: string, at: bigint, payload?: () => string): void {
    if (this.hook === null) return;
    const k = `${kind}:${value}|${messageType}|${at}`;
    if (this.seen.size > SEEN_LIMIT) this.seen.clear();
    if (this.seen.has(k)) return;
    this.seen.add(k);
    if (!this.hook.markTimeAlias('serve', kind, value, messageType, at, payload)) this.seen.delete(k);
  }
}
