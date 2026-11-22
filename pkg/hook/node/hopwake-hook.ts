// Hopwake hook for Node services: lets a service say that it took in, stored,
// served, passed on or dropped readings, for hops no tap can watch from outside.
//
//   const served = new Hook({ tenant: 'reference', hop: 'hook:api.served' });
//   served.mark('serve', 'dev-00042', 1683);
//   served.markTime('store', 'SN00000042', 'telemetry.measurements.Measurement', at);
//
// Marks are hop events sent as OTLP/JSON spans to Hopwake's collector, keyed
// by the same journey ID a tap derives. They are batched, sent at least once
// a second, and dropped quietly when Hopwake cannot be reached: the service
// is never slowed or stopped by its hook. A reading is marked served only the
// first time, however often it is asked for.
//
// While someone watches a device in Hopwake, a mark can carry what the
// service holds of the reading (a payload sample): pass its JSON as the last
// argument, or a function that returns it, built only for watched devices.
// A drop mark can say why the reading was dropped:
//
//   ingest.mark('drop', 'dev-00042', 1683, { reason: 'humidity_percent 140 is outside 0 to 100' });
//
// The contract every hook follows is in docs/hooks.md. This file has no
// dependencies, so it can be copied into a service as it is.
import { createHash, randomBytes } from 'node:crypto';

/**
 * What happened to a reading: the service kept it (store), handed it to
 * someone (serve), took it in, such as an ingest service accepting a device's
 * request (receive), passed it on and had it acknowledged where it went, such
 * as a worker whose publish a stream confirmed (route), or refused or lost it
 * (drop).
 */
export type Op = 'store' | 'serve' | 'receive' | 'route' | 'drop';

const OPS: ReadonlySet<string> = new Set<Op>(['store', 'serve', 'receive', 'route', 'drop']);

export interface HookConfig {
  tenant?: string; // default $HOPWAKE_TENANT; required
  hop: string; // matches a hook source in the rules file: "hook:" + match
  endpoint?: string; // default $HOPWAKE_OTLP_ENDPOINT, else http://localhost:4318
  service?: string; // service.name on the spans; default the hop
  // The rules file's time_precision, in milliseconds or as a duration such
  // as '1s' or '500ms'; default $HOPWAKE_TIME_PRECISION, else the time as given.
  timePrecision?: number | string;
  // The journey service's base URL, for markTimeAlias and payload samples;
  // default $HOPWAKE_API.
  aliases?: string;
  maxQueue?: number; // marks waiting to be sent; default 50,000
}

const NS = 1_000_000_000n;
const SERVED_LIMIT = 100_000;
const BATCH = 1000;
const SEND_TIMEOUT_MS = 3000;
const CLOSE_WAIT_MS = 5000;
const ALIAS_EVERY_MS = 5000;
const CAPTURE_EVERY_MS = 5000;
const PAYLOAD_MAX_BYTES = 16_384;

/** What a blanked field is replaced with in a payload sample. */
export const REDACTED = '\u2039redacted\u203a'; // ‹redacted›

/**
 * A payload sample for a mark: the reading as the service holds it at this
 * hop (the row it stored, the response it served), as JSON text, or a
 * function returning it that is called only when the device is watched.
 */
export type Payload = string | (() => string);

/** What one mark may carry besides the reading's identity. */
export interface MarkOptions {
  payload?: Payload; // a payload sample, as the payload argument
  // Why the service dropped the reading. Sent only with a drop mark, and
  // only when not empty.
  reason?: string;
}

// The last argument of a mark: a payload, or options with a payload and a reason.
function optionsOf(arg: Payload | MarkOptions | undefined): MarkOptions {
  if (arg === undefined || typeof arg === 'string' || typeof arg === 'function') return { payload: arg };
  return arg;
}

function field(s: string): Buffer {
  const b = Buffer.from(s, 'utf8');
  const n = Buffer.alloc(4);
  n.writeUInt32BE(b.length);
  return Buffer.concat([n, b]);
}

function digest(h: ReturnType<typeof createHash>): string {
  const id = h.digest().subarray(0, 16);
  if (id.every((x) => x === 0)) id[15] = 1;
  return id.toString('hex');
}

/** The journey ID of one reading, as Hopwake derives it (32 hex characters). */
export function journeyId(tenant: string, device: string, seq: number | bigint, boot = ''): string {
  const h = createHash('sha256');
  h.update(field('hopwake/journey/v1'));
  h.update(field(tenant));
  h.update(field(device));
  if (boot !== '') h.update(field(`boot:${boot}`));
  const s = Buffer.alloc(8);
  s.writeBigUInt64BE(BigInt(seq));
  h.update(s);
  return digest(h);
}

/**
 * The journey ID of a reading with no sequence number: device, message type
 * and its own time, rounded down to precisionNs.
 */
export function timeJourneyId(tenant: string, device: string, messageType: string, at: Date | bigint, precisionNs: bigint | number = 0n): string {
  const h = createHash('sha256');
  h.update(field('hopwake/journey/time/v1'));
  h.update(field(tenant));
  h.update(field(device));
  h.update(field(`type:${messageType}`));
  h.update(field(`time:${formatTime(at, precisionNs)}`));
  return digest(h);
}

function toNanos(at: Date | bigint): bigint {
  return typeof at === 'bigint' ? at : BigInt(at.getTime()) * 1_000_000n;
}

// Go's zero time (1 January of year 1) to the Unix epoch. Rounding down from
// there is the same as from the epoch for every precision the contract
// allows, and agrees with the taps for any other.
const YEAR1_TO_UNIX_NS = 62_135_596_800n * NS;

/**
 * A reading's time as it enters a journey ID: rounded down to precisionNs
 * (0 keeps it), in UTC, with up to nine fraction digits and no trailing zeros.
 * A bigint is nanoseconds since the Unix epoch.
 */
export function formatTime(at: Date | bigint, precisionNs: bigint | number = 0n): string {
  let ns = toNanos(at);
  const p = BigInt(precisionNs);
  if (p > 0n) ns -= (((ns + YEAR1_TO_UNIX_NS) % p) + p) % p;
  let sec = ns / NS;
  if (ns % NS < 0n) sec -= 1n;
  const frac = (ns - sec * NS).toString().padStart(9, '0').replace(/0+$/, '');
  const whole = new Date(Number(sec) * 1000).toISOString().slice(0, 19);
  return frac === '' ? `${whole}Z` : `${whole}.${frac}Z`;
}

/** An alias as it travels on hop events: "kind:value". */
export function formatAlias(kind: string, value: string): string {
  return `${kind}:${value}`;
}

const UNITS: Record<string, bigint> = {
  ns: 1n,
  us: 1000n,
  'µs': 1000n, // U+00B5
  'μs': 1000n, // U+03BC
  ms: 1_000_000n,
  s: NS,
  m: 60n * NS,
  h: 3600n * NS,
};
const MAX = 1n << 63n;

/**
 * Reads a duration as Go's time.ParseDuration does ('1s', '500ms', '1m30s',
 * '1.5h') and returns nanoseconds. Throws on anything else.
 */
export function parseDuration(text: string): bigint {
  const bad = (why: string) => new Error(`hook: ${why} in duration ${JSON.stringify(text)}`);
  let s = text;
  let neg = false;
  if (s !== '' && (s[0] === '-' || s[0] === '+')) {
    neg = s[0] === '-';
    s = s.slice(1);
  }
  if (s === '0') return 0n;
  if (s === '') throw bad('nothing');
  const digit = (c: string | undefined) => c !== undefined && c >= '0' && c <= '9';
  let d = 0n;
  while (s !== '') {
    if (!(s[0] === '.' || digit(s[0]))) throw bad('no number');
    let i = 0;
    let v = 0n;
    while (digit(s[i])) {
      v = v * 10n + BigInt(s[i]);
      if (v > MAX) throw bad('overflow');
      i++;
    }
    const pre = i > 0;
    s = s.slice(i);
    let f = 0n;
    let scale = 1;
    let post = false;
    if (s[0] === '.') {
      s = s.slice(1);
      let j = 0;
      let overflow = false;
      while (digit(s[j])) {
        if (!overflow) {
          const y = f * 10n + BigInt(s[j]);
          if (y > MAX) overflow = true;
          else {
            f = y;
            scale *= 10;
          }
        }
        j++;
      }
      post = j > 0;
      s = s.slice(j);
    }
    if (!pre && !post) throw bad('no number');
    let k = 0;
    while (k < s.length && s[k] !== '.' && !digit(s[k])) k++;
    if (k === 0) throw bad('no unit');
    const unit = UNITS[s.slice(0, k)];
    if (unit === undefined) throw bad(`unknown unit ${JSON.stringify(s.slice(0, k))}`);
    s = s.slice(k);
    if (v > MAX / unit) throw bad('overflow');
    v *= unit;
    if (f > 0n) {
      v += BigInt(Math.trunc(Number(f) * (Number(unit) / scale)));
      if (v > MAX) throw bad('overflow');
    }
    d += v;
    if (d > MAX) throw bad('overflow');
  }
  if (neg) return -d;
  if (d > MAX - 1n) throw bad('overflow');
  return d;
}

// A precision given in code (milliseconds or a duration), or 0n for none.
function precisionOf(v: number | string | undefined): bigint {
  try {
    if (typeof v === 'number') return Number.isFinite(v) && v > 0 ? BigInt(Math.round(v * 1e6)) : 0n;
    if (typeof v === 'string' && v !== '') return parseDuration(v);
  } catch {
    // An unreadable precision keeps times as given, as in the Go hook.
  }
  return 0n;
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

// Blanks one dotted path: at the last part the value, before it into an
// object or into each object directly inside an array. A missing part ends it.
function redactPath(m: Record<string, unknown>, path: string[]): void {
  if (!Object.hasOwn(m, path[0])) return;
  if (path.length === 1) {
    m[path[0]] = REDACTED;
    return;
  }
  const v = m[path[0]];
  if (isObject(v)) redactPath(v, path.slice(1));
  else if (Array.isArray(v)) {
    for (const e of v) if (isObject(e)) redactPath(e, path.slice(1));
  }
}

/**
 * A payload sample as it is sent (docs/hooks.md, "Payload samples"): the
 * JSON object with each redact path blanked, as compact JSON, or null when
 * it is not a JSON object or is larger than 16 KB once redacted.
 */
export function preparePayload(payload: string, redact: readonly string[]): string | null {
  let doc: unknown;
  try {
    // A number too large for a double is not JSON a hook can keep.
    doc = JSON.parse(payload, (_k, v) => {
      if (typeof v === 'number' && !Number.isFinite(v)) throw new Error('number out of range');
      return v;
    });
  } catch {
    return null;
  }
  if (!isObject(doc)) return null;
  for (const p of redact) redactPath(doc, p.split('.'));
  const out = JSON.stringify(doc);
  return Buffer.byteLength(out, 'utf8') > PAYLOAD_MAX_BYTES ? null : out;
}

type Attr = { key: string; value: { stringValue?: string; intValue?: string } };
type Span = { traceId: string; spanId: string; name: string; kind: number; startTimeUnixNano: string; endTimeUnixNano: string; attributes: Attr[] };

function spanId(): string {
  for (;;) {
    const b = randomBytes(8);
    if (!b.every((x) => x === 0)) return b.toString('hex');
  }
}

export class Hook {
  private readonly tenant: string;
  private readonly hop: string;
  private readonly endpoint: string;
  private readonly service: string;
  private readonly precisionNs: bigint;
  private readonly aliasURL: string;
  private readonly maxQueue: number;
  private queue: Span[] = [];
  private served = new Set<string>();
  private pairs = new Map<string, string>(); // kind:value → device
  // The capture list; null until the first one arrives, when nothing is watched.
  private capture: { redact: string[]; until: Map<string, number> } | null = null;
  private readonly timer: NodeJS.Timeout;
  private aliasTimer: NodeJS.Timeout | undefined;
  private aliasAbort: AbortController | undefined;
  private captureTimer: NodeJS.Timeout | undefined;
  private captureAbort: AbortController | undefined;
  private sending: Promise<void> = Promise.resolve();
  private busy = false;
  private closed = false;

  constructor(cfg: HookConfig) {
    const env = process.env;
    this.tenant = cfg.tenant || env.HOPWAKE_TENANT || '';
    this.hop = cfg.hop || '';
    if (this.tenant === '' || this.hop === '') throw new Error('hook: tenant and hop are required');
    this.endpoint = (cfg.endpoint || env.HOPWAKE_OTLP_ENDPOINT || 'http://localhost:4318').replace(/\/+$/, '');
    this.service = cfg.service || this.hop;
    const given = cfg.timePrecision !== undefined && cfg.timePrecision !== 0 && cfg.timePrecision !== '';
    this.precisionNs = given ? precisionOf(cfg.timePrecision) : precisionOf(env.HOPWAKE_TIME_PRECISION);
    this.aliasURL = (cfg.aliases || env.HOPWAKE_API || '').replace(/\/+$/, '');
    this.maxQueue = cfg.maxQueue ?? 50_000;
    this.timer = setInterval(() => {
      if (!this.busy) void this.flush();
    }, 1000);
    this.timer.unref();
    if (this.aliasURL !== '') {
      this.followAliases();
      this.followCapture();
    }
  }

  /**
   * Marks one reading with a sequence number. Every mark takes an optional
   * last argument: a payload sample, sent only while the device is watched,
   * or MarkOptions with a payload and, for a drop mark, its reason.
   */
  mark(op: Op, device: string, seq: number | bigint, payload?: Payload | MarkOptions): void {
    this.seqMark(op, device, '', seq, optionsOf(payload));
  }

  /** mark for sources with a boot counter. */
  markBoot(op: Op, device: string, boot: string, seq: number | bigint, payload?: Payload | MarkOptions): void {
    this.seqMark(op, device, boot, seq, optionsOf(payload));
  }

  /** Marks a reading known by its device, message type and the time the device gave it. */
  markTime(op: Op, device: string, messageType: string, at: Date | bigint, payload?: Payload | MarkOptions): void {
    this.timeMark(op, device, '', messageType, at, optionsOf(payload));
  }

  /**
   * markTime at a hop that knows both the device and another name it goes by
   * further down, such as an asset ID. Hopwake learns the pair from it.
   */
  markTimeTeach(op: Op, device: string, aliasKind: string, aliasValue: string, messageType: string, at: Date | bigint, payload?: Payload | MarkOptions): void {
    this.timeMark(op, device, formatAlias(aliasKind, aliasValue), messageType, at, optionsOf(payload));
  }

  /**
   * markTime for a hop that knows the device only by an alias. Returns false,
   * and marks nothing, when Hopwake has not learned the alias yet. The
   * payload is sent when the device the alias resolves to is watched.
   */
  markTimeAlias(op: Op, aliasKind: string, aliasValue: string, messageType: string, at: Date | bigint, payload?: Payload | MarkOptions): boolean {
    const alias = formatAlias(aliasKind, aliasValue);
    const device = this.pairs.get(alias);
    if (device === undefined) return false;
    this.timeMark(op, device, alias, messageType, at, optionsOf(payload));
    return true;
  }

  /**
   * Whether a mark for the device would carry its payload now: someone
   * watches it in Hopwake. For services that would rather not build the
   * payload otherwise.
   */
  watching(device: string): boolean {
    const until = this.capture?.until.get(device);
    return until !== undefined && until > Date.now();
  }

  /** Sends what is queued. */
  flush(): Promise<void> {
    const run = this.sending.then(() => this.sendQueued(Date.now() + CLOSE_WAIT_MS));
    this.sending = run;
    return run;
  }

  /** Sends what is queued, waiting at most a few seconds, and stops the hook. */
  async close(): Promise<void> {
    if (this.closed) return this.sending;
    this.closed = true;
    clearInterval(this.timer);
    clearTimeout(this.aliasTimer);
    this.aliasAbort?.abort();
    clearTimeout(this.captureTimer);
    this.captureAbort?.abort();
    await this.flush();
  }

  private seqMark(op: Op, device: string, boot: string, seq: number | bigint, opts: MarkOptions): void {
    try {
      if (!OPS.has(op)) return; // not an op a hook can mark
      const id = journeyId(this.tenant, device, seq, boot);
      if (!this.firstServe(op, id)) return;
      this.push(op, id, device, BigInt.asIntN(64, BigInt(seq)).toString(), '', '', opts);
    } catch {
      // A sequence number that is not one: the mark is dropped.
    }
  }

  private timeMark(op: Op, device: string, alias: string, messageType: string, at: Date | bigint, opts: MarkOptions): void {
    try {
      if (!OPS.has(op)) return; // not an op a hook can mark
      const id = timeJourneyId(this.tenant, device, messageType, at, this.precisionNs);
      if (!this.firstServe(op, id)) return;
      this.push(op, id, device, '0', messageType, alias, opts);
    } catch {
      // A time that is not one: the mark is dropped.
    }
  }

  // The payload to attach to a mark of the device, or null: only for a
  // watched device, and a function is called only then.
  private sample(device: string, payload: Payload | undefined): string | null {
    if (payload === undefined || this.capture === null || !this.watching(device)) return null;
    try {
      const text = typeof payload === 'function' ? payload() : payload;
      return typeof text === 'string' ? preparePayload(text, this.capture.redact) : null;
    } catch {
      return null; // the service's payload function failed: the mark goes without it
    }
  }

  private firstServe(op: Op, id: string): boolean {
    if (op !== 'serve') return true;
    if (this.served.has(id)) return false;
    if (this.served.size >= SERVED_LIMIT) this.served.clear();
    this.served.add(id);
    return true;
  }

  private push(op: Op, id: string, device: string, seq: string, messageType: string, alias: string, opts: MarkOptions): void {
    if (this.closed || this.queue.length >= this.maxQueue) return; // Hopwake is away; drop rather than grow
    const now = (BigInt(Date.now()) * 1_000_000n).toString();
    const s = (key: string, v: string): Attr => ({ key, value: { stringValue: v } });
    const attributes: Attr[] = [
      s('hopwake.schema', 'hop/v1'),
      s('hopwake.tenant', this.tenant),
      s('hopwake.device.id', device),
      { key: 'hopwake.seq', value: { intValue: seq } },
      s('hopwake.journey.id', id),
      s('hopwake.hop', this.hop),
      s('hopwake.op', op),
      s('hopwake.correlation', 'derived'),
      { key: 'hopwake.payload.bytes', value: { intValue: '0' } },
      s('messaging.system', 'hook'),
    ];
    if (messageType !== '') attributes.push(s('hopwake.message.type', messageType));
    if (alias !== '') attributes.push(s('hopwake.device.alias', alias));
    if (op === 'drop' && typeof opts.reason === 'string' && opts.reason !== '') attributes.push(s('hopwake.reason', opts.reason));
    const sample = this.sample(device, opts.payload);
    if (sample !== null) attributes.push(s('hopwake.payload', sample));
    this.queue.push({
      traceId: id,
      spanId: spanId(),
      name: `hop ${this.hop}`,
      kind: 5, // consumer
      startTimeUnixNano: now,
      endTimeUnixNano: now,
      attributes,
    });
  }

  private async sendQueued(deadline: number): Promise<void> {
    this.busy = true;
    try {
      while (this.queue.length > 0 && Date.now() < deadline) {
        // A batch that fails is lost; the rest waits for the next tick.
        if (!(await this.send(this.queue.splice(0, BATCH), deadline))) break;
      }
    } finally {
      this.busy = false;
    }
  }

  private async send(spans: Span[], deadline: number): Promise<boolean> {
    const body = {
      resourceSpans: [{
        resource: { attributes: [{ key: 'service.name', value: { stringValue: this.service } }] },
        scopeSpans: [{ scope: { name: 'hopwake/hook' }, spans }],
      }],
    };
    const stop = new AbortController();
    const timer = setTimeout(() => stop.abort(), Math.max(0, Math.min(SEND_TIMEOUT_MS, deadline - Date.now())));
    timer.unref();
    try {
      const res = await fetch(`${this.endpoint}/v1/traces`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...authHeader() },
        body: JSON.stringify(body),
        signal: stop.signal,
      });
      await res.arrayBuffer();
      return res.ok;
    } catch {
      return false; // Hopwake is not reachable: these marks are lost, the service carries on.
    } finally {
      clearTimeout(timer);
    }
  }

  // Fetches the alias list now and every 5 seconds; a failed fetch keeps the copy.
  private followAliases(): void {
    const stop = new AbortController();
    this.aliasAbort = stop;
    const timer = setTimeout(() => stop.abort(), SEND_TIMEOUT_MS);
    timer.unref();
    fetch(`${this.aliasURL}/api/aliases`, { signal: stop.signal, headers: authHeader() })
      .then(async (res) => {
        if (!res.ok) {
          await res.arrayBuffer();
          return;
        }
        const list: unknown = await res.json();
        if (!Array.isArray(list)) return;
        const pairs = new Map<string, string>();
        for (const p of list) {
          if (p && typeof p.kind === 'string' && typeof p.value === 'string' && typeof p.device === 'string') {
            pairs.set(formatAlias(p.kind, p.value), p.device);
          }
        }
        this.pairs = pairs;
      })
      .catch(() => {})
      .finally(() => {
        clearTimeout(timer);
        if (this.closed) return;
        this.aliasTimer = setTimeout(() => this.followAliases(), ALIAS_EVERY_MS);
        this.aliasTimer.unref();
      });
  }

  // Fetches the capture list (watched devices and the redact list) now and
  // every 5 seconds; a failed fetch, or a list that cannot be read, keeps the copy.
  private followCapture(): void {
    const stop = new AbortController();
    this.captureAbort = stop;
    const timer = setTimeout(() => stop.abort(), SEND_TIMEOUT_MS);
    timer.unref();
    fetch(`${this.aliasURL}/api/capture`, { signal: stop.signal, headers: authHeader() })
      .then(async (res) => {
        if (!res.ok) {
          await res.arrayBuffer();
          return;
        }
        const list = readCapture(await res.json());
        if (list !== null) this.capture = list;
      })
      .catch(() => {})
      .finally(() => {
        clearTimeout(timer);
        if (this.closed) return;
        this.captureTimer = setTimeout(() => this.followCapture(), CAPTURE_EVERY_MS);
        this.captureTimer.unref();
      });
  }
}

// Reads GET /api/capture: {"redact": [...], "watches": [{"device", "until"}]}.
// Null for anything else, as the Go hook refuses a list it cannot decode.
function readCapture(body: unknown): { redact: string[]; until: Map<string, number> } | null {
  if (!isObject(body) || !Array.isArray(body.redact) || !body.redact.every((r) => typeof r === 'string')) return null;
  const watches = body.watches ?? [];
  if (!Array.isArray(watches)) return null;
  const until = new Map<string, number>();
  for (const w of watches) {
    if (w === null) continue;
    // A missing or null field is Go's zero value: no device, a time long past.
    const device = isObject(w) ? (w.device ?? '') : null;
    const at = isObject(w) ? (w.until ?? null) : undefined;
    if (typeof device !== 'string' || (at !== null && typeof at !== 'string')) return null;
    const t = at === null ? -Infinity : Date.parse(at);
    if (Number.isNaN(t)) return null;
    until.set(device, t);
  }
  return { redact: body.redact as string[], until };
}

// The hook's token (HOPWAKE_TOKEN), when set: the writer and tap roles for
// its project.
function authHeader(): Record<string, string> {
  const token = process.env.HOPWAKE_TOKEN;
  return token ? { authorization: `Bearer ${token}` } : {};
}
