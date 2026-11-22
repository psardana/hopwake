import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { Hook, formatAlias, formatTime, journeyId, parseDuration, preparePayload, timeJourneyId, type HookConfig } from './hopwake-hook.ts';

const vectors = JSON.parse(readFileSync(new URL('../testdata/vectors.json', import.meta.url), 'utf8'));

test('journey IDs of readings with a sequence number', () => {
  for (const v of vectors.seq) {
    assert.equal(journeyId(v.tenant, v.device, BigInt(v.seq), v.boot), v.id, JSON.stringify(v));
  }
});

test('times and journey IDs of readings known by time', () => {
  for (const v of vectors.time) {
    const ns = BigInt(v.unix_nanos);
    const p = BigInt(v.precision_ns);
    assert.equal(formatTime(ns, p), v.formatted, JSON.stringify(v));
    assert.equal(timeJourneyId(v.tenant, v.device, v.type, ns, p), v.id, JSON.stringify(v));
    if (v.resolution === 's' || v.resolution === 'ms') {
      const at = new Date(Number(ns / 1_000_000n));
      assert.equal(formatTime(at, p), v.formatted, JSON.stringify(v));
      assert.equal(timeJourneyId(v.tenant, v.device, v.type, at, p), v.id, JSON.stringify(v));
    }
  }
});

test('aliases', () => {
  for (const v of vectors.alias) assert.equal(formatAlias(v.kind, v.value), v.formatted);
});

test('payloads prepared as the shared vectors say', () => {
  assert.ok(vectors.redact.length > 0);
  for (const v of vectors.redact) {
    const got = preparePayload(v.payload, v.redact);
    const label = JSON.stringify({ payload: v.payload.slice(0, 80), redact: v.redact });
    if (v.want === null) assert.equal(got, null, label);
    else {
      assert.notEqual(got, null, label);
      assert.deepEqual(JSON.parse(got!), v.want, label);
    }
  }
});

test('payload preparation details', () => {
  assert.equal(preparePayload('{"__proto__":{"a":1},"b":2}', ['__proto__']), '{"__proto__":"\u2039redacted\u203a","b":2}');
  assert.equal(preparePayload('{"a":{}}', ['toString', 'a.constructor']), '{"a":{}}');
  assert.equal(preparePayload('{"a":1e400}', []), null);
  assert.equal(preparePayload(' {"a" : [1, {"b": "x"}]} ', ['a.b']), '{"a":[1,{"b":"‹redacted›"}]}');
  // 16,384 bytes of UTF-8, not characters.
  const fits = `{"n":"${'ü'.repeat((16384 - 8) / 2)}"}`;
  assert.equal(Buffer.byteLength(fits), 16384);
  assert.equal(preparePayload(fits, []), fits);
  assert.equal(preparePayload(`{"n":"${'ü'.repeat((16384 - 8) / 2)}x"}`, []), null);
});

test('durations read as Go reads them', () => {
  const ok: [string, bigint][] = [
    ['0', 0n], ['1s', 1_000_000_000n], ['500ms', 500_000_000n], ['1m', 60_000_000_000n],
    ['1h30m', 5_400_000_000_000n], ['1.5s', 1_500_000_000n], ['.5s', 500_000_000n], ['10µs', 10_000n],
    ['10us', 10_000n], ['7ns', 7n], ['-1s', -1_000_000_000n], ['+2s', 2_000_000_000n],
  ];
  for (const [s, want] of ok) assert.equal(parseDuration(s), want, s);
  for (const s of ['', '1', 's', '1x', '.s', '1s2', '-', '9999999999h']) assert.throws(() => parseDuration(s), undefined, s);
});

// A stand-in for Hopwake: collects spans and serves an alias list and a
// capture list (change capture to change what it serves; a status other
// than 200 fails the fetch).
type Got = { service: string; span: any; attrs: Record<string, string> };
type Capture = { status: number; body: unknown };
async function hopwake(aliases: unknown = [], capture: Capture = { status: 200, body: { redact: [], watches: [] } }) {
  const got: Got[] = [];
  const captureAuth: (string | undefined)[] = [];
  const served = { capture };
  const server: Server = createServer(async (req: IncomingMessage, res) => {
    if (req.method === 'GET' && req.url === '/api/aliases') {
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(aliases));
      return;
    }
    if (req.method === 'GET' && req.url === '/api/capture') {
      captureAuth.push(req.headers.authorization);
      res.statusCode = served.capture.status;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(served.capture.body));
      return;
    }
    let body = '';
    for await (const chunk of req) body += chunk;
    for (const rs of JSON.parse(body).resourceSpans) {
      const service = rs.resource.attributes.find((a: any) => a.key === 'service.name').value.stringValue;
      for (const ss of rs.scopeSpans) {
        for (const span of ss.spans) {
          const attrs: Record<string, string> = {};
          for (const a of span.attributes) attrs[a.key] = a.value.stringValue ?? a.value.intValue;
          got.push({ service, span, attrs });
        }
      }
    }
    res.end('{}');
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as { port: number };
  const url = `http://127.0.0.1:${port}`;
  return { got, url, served, captureAuth, close: () => new Promise((r) => server.close(r)) };
}

function hookFor(url: string, cfg: Partial<HookConfig> = {}): Hook {
  return new Hook({ tenant: 'conformance', hop: 'hook:test', endpoint: url, aliases: url, ...cfg });
}

async function until(ok: () => boolean, ms = 3000) {
  const end = Date.now() + ms;
  while (!ok()) {
    if (Date.now() > end) throw new Error('timed out');
    await new Promise((r) => setTimeout(r, 10));
  }
}

const at = new Date('2026-11-18T10:00:00.750Z');
const typ = 'telemetry.measurements.Measurement';

test('a mark on the wire', async () => {
  const hw = await hopwake();
  const h = hookFor(hw.url, { service: 'svc' });
  h.mark('store', 'dev-00042', 1683);
  await h.close();
  await hw.close();
  assert.equal(hw.got.length, 1);
  const { service, span, attrs } = hw.got[0];
  const id = journeyId('conformance', 'dev-00042', 1683);
  assert.equal(service, 'svc');
  assert.equal(span.traceId, id);
  assert.match(span.spanId, /^[0-9a-f]{16}$/);
  assert.notEqual(span.spanId, '0000000000000000');
  assert.equal(span.name, 'hop hook:test');
  assert.equal(span.kind, 5);
  assert.equal(span.startTimeUnixNano, span.endTimeUnixNano);
  assert.ok(Math.abs(Number(BigInt(span.startTimeUnixNano) / 1_000_000n) - Date.now()) < 60_000);
  assert.deepEqual(attrs, {
    'hopwake.schema': 'hop/v1',
    'hopwake.tenant': 'conformance',
    'hopwake.device.id': 'dev-00042',
    'hopwake.seq': '1683',
    'hopwake.journey.id': id,
    'hopwake.hop': 'hook:test',
    'hopwake.op': 'store',
    'hopwake.correlation': 'derived',
    'hopwake.payload.bytes': '0',
    'messaging.system': 'hook',
  });
});

test('a reading is marked served once, stored always', async () => {
  const hw = await hopwake();
  const h = hookFor(hw.url);
  h.mark('serve', 'dev-00042', 1683);
  h.mark('serve', 'dev-00042', 1683);
  h.markBoot('serve', 'dev-00042', '7', 1683);
  h.markTime('serve', 'SN00000042', typ, at);
  h.markTime('serve', 'SN00000042', typ, at);
  h.mark('store', 'dev-00042', 1683);
  h.mark('store', 'dev-00042', 1683);
  await h.close();
  await hw.close();
  assert.deepEqual(hw.got.map((g) => g.attrs['hopwake.op']), ['serve', 'serve', 'serve', 'store', 'store']);
});

test('receive and drop marks; a reason goes only with a drop', async () => {
  const hw = await hopwake([{ kind: 'assetId', value: '100042', device: 'SN00000042' }], watchList('SN00000042'));
  const h = hookFor(hw.url, { timePrecision: '1s' });
  await until(() => h.watching('SN00000042') && h.markTimeAlias('store', 'assetId', '100042', typ, at));
  h.mark('receive', 'dev-00042', 1, { reason: 'not sent: receive' });
  h.mark('drop', 'dev-00042', 2, { reason: 'humidity_percent 140 is outside 0 to 100' });
  h.mark('drop', 'dev-00042', 3);
  h.mark('drop', 'dev-00042', 4, { reason: '' });
  h.markBoot('drop', 'dev-00042', '7', 5, { reason: 'boot' });
  h.markTime('drop', 'SN00000042', typ, at, { reason: 'time', payload: sample });
  h.markTimeTeach('drop', 'SN00000042', 'assetId', '100042', typ, at, { reason: 'teach' });
  assert.ok(h.markTimeAlias('drop', 'assetId', '100042', typ, at, { reason: 'alias' }));
  h.mark('store', 'dev-00042', 6, { reason: 'not sent: store' });
  h.mark('serve', 'dev-00042', 7, { reason: 'not sent: serve', payload: sample });
  h.mark('route', 'dev-00042', 9, { reason: 'not sent: route' });
  (h as any).mark('lose', 'dev-00042', 8); // not an op: dropped
  await h.close();
  await hw.close();
  hw.got.shift(); // the store mark that waited for the lists
  const got = hw.got.map((g) => [g.attrs['hopwake.op'], g.attrs['hopwake.seq'], g.attrs['hopwake.device.alias'] ?? '', g.attrs['hopwake.reason'] ?? null]);
  assert.deepEqual(got, [
    ['receive', '1', '', null],
    ['drop', '2', '', 'humidity_percent 140 is outside 0 to 100'],
    ['drop', '3', '', null],
    ['drop', '4', '', null],
    ['drop', '5', '', 'boot'],
    ['drop', '0', '', 'time'],
    ['drop', '0', 'assetId:100042', 'teach'],
    ['drop', '0', 'assetId:100042', 'alias'],
    ['store', '6', '', null],
    ['serve', '7', '', null],
    ['route', '9', '', null],
  ]);
  assert.deepEqual(JSON.parse(hw.got[5].attrs['hopwake.payload']), sampleRedacted); // options carry the payload too
});

test('time, teach and alias marks', async () => {
  const hw = await hopwake([{ kind: 'assetId', value: '100042', device: 'SN00000042' }]);
  const h = hookFor(hw.url, { timePrecision: '1s' });
  h.markTime('store', 'meter-7', '', at);
  assert.equal(h.markTimeAlias('serve', 'assetId', '100042', typ, at), false); // the list has not arrived yet
  await until(() => h.markTimeAlias('serve', 'assetId', '100042', typ, at));
  h.markTimeTeach('store', 'SN00000042', 'assetId', '100042', typ, at);
  await h.close();
  await hw.close();
  const [plain, alias, teach] = hw.got.map((g) => g.attrs);
  assert.equal(plain['hopwake.journey.id'], timeJourneyId('conformance', 'meter-7', '', 1_794_996_000_000_000_000n));
  assert.equal(plain['hopwake.seq'], '0');
  assert.equal(plain['hopwake.message.type'], undefined);
  assert.equal(plain['hopwake.device.alias'], undefined);
  const id = timeJourneyId('conformance', 'SN00000042', typ, at, 1_000_000_000n);
  for (const a of [alias, teach]) {
    assert.equal(a['hopwake.journey.id'], id);
    assert.equal(a['hopwake.device.id'], 'SN00000042');
    assert.equal(a['hopwake.message.type'], typ);
    assert.equal(a['hopwake.device.alias'], 'assetId:100042');
    assert.equal(a['hopwake.seq'], '0');
  }
  assert.equal(alias['hopwake.op'], 'serve');
  assert.equal(teach['hopwake.op'], 'store');
});

test('an unknown alias marks nothing', async () => {
  const hw = await hopwake([{ kind: 'assetId', value: '100042', device: 'SN00000042' }]);
  const h = hookFor(hw.url);
  await until(() => h.markTimeAlias('store', 'assetId', '100042', typ, at));
  assert.equal(h.markTimeAlias('serve', 'assetId', '999999', typ, at), false);
  assert.equal(h.markTimeAlias('serve', 'vin', '100042', typ, at), false);
  await h.close();
  const noList = hookFor(hw.url, { aliases: undefined });
  assert.equal(noList.markTimeAlias('serve', 'assetId', '100042', typ, at), false);
  await noList.close();
  await hw.close();
  assert.equal(hw.got.length, 1);
});

test('settings come from the environment unless given in code', async () => {
  const hw = await hopwake([{ kind: 'assetId', value: '1', device: 'D1' }]);
  const saved = { ...process.env };
  Object.assign(process.env, { HOPWAKE_TENANT: 'envtenant', HOPWAKE_OTLP_ENDPOINT: hw.url, HOPWAKE_API: hw.url, HOPWAKE_TIME_PRECISION: '1m' });
  try {
    const h = new Hook({ hop: 'hook:test' });
    await until(() => h.markTimeAlias('store', 'assetId', '1', typ, at));
    const given = new Hook({ tenant: 'mine', hop: 'hook:test', timePrecision: 500 });
    given.markTime('store', 'D1', typ, at);
    await h.close();
    await given.close();
  } finally {
    process.env = saved;
  }
  await hw.close();
  const [env, code] = hw.got.map((g) => g.attrs);
  assert.equal(env['hopwake.tenant'], 'envtenant');
  assert.equal(env['hopwake.journey.id'], timeJourneyId('envtenant', 'D1', typ, at, 60_000_000_000n));
  assert.equal(code['hopwake.tenant'], 'mine');
  assert.equal(code['hopwake.journey.id'], timeJourneyId('mine', 'D1', typ, at, 500_000_000n));
  assert.equal(hw.got[0].service, 'hook:test');
});

test('a hook needs a tenant and a hop', () => {
  const saved = process.env.HOPWAKE_TENANT;
  delete process.env.HOPWAKE_TENANT;
  try {
    assert.throws(() => new Hook({ hop: 'hook:test' }));
    assert.throws(() => new Hook({ tenant: 't', hop: '' }));
  } finally {
    if (saved !== undefined) process.env.HOPWAKE_TENANT = saved;
  }
});

test('a full queue drops new marks', async () => {
  const hw = await hopwake();
  const h = hookFor(hw.url, { maxQueue: 3 });
  for (let seq = 1; seq <= 5; seq++) h.mark('store', 'dev-00042', seq);
  await h.close();
  await hw.close();
  assert.deepEqual(hw.got.map((g) => g.attrs['hopwake.seq']), ['1', '2', '3']);
});

test('bad input never throws into the service', async () => {
  const h = hookFor('http://127.0.0.1:9', { aliases: undefined });
  h.mark('store', 'd', -1);
  h.mark('store', 'd', 1.5);
  h.markTime('store', 'd', typ, new Date('not a time'));
  await h.close();
});

test('an unreachable endpoint costs the service nothing', async () => {
  // Port 9 on loopback refuses connections.
  const h = hookFor('http://127.0.0.1:9');
  const start = Date.now();
  for (let seq = 0; seq < 10_000; seq++) h.mark('store', 'dev-00042', seq);
  assert.ok(Date.now() - start < 2000, 'marking took too long');
  const closing = Date.now();
  await h.close();
  assert.ok(Date.now() - closing < 1000, `close took ${Date.now() - closing} ms`);
});

test('a send that hangs is given up on after 3 seconds', async () => {
  const sockets = new Set<any>();
  const silent = createServer(() => {}); // never answers
  silent.on('connection', (s) => sockets.add(s));
  silent.listen(0, '127.0.0.1');
  await once(silent, 'listening');
  const { port } = silent.address() as { port: number };
  const h = hookFor(`http://127.0.0.1:${port}`, { aliases: undefined });
  h.mark('store', 'dev-00042', 1);
  const start = Date.now();
  await h.close();
  const took = Date.now() - start;
  for (const s of sockets) s.destroy();
  silent.close();
  assert.ok(took >= 2500 && took < 4500, `close took ${took} ms`);
});

test('the conformance program fails when an unknown alias is marked', async () => {
  // This Hopwake knows 999999 too, so step 8 must fail.
  const hw = await hopwake([
    { kind: 'assetId', value: '100042', device: 'SN00000042' },
    { kind: 'assetId', value: '999999', device: 'SN00000999' },
  ]);
  const child = spawn(process.execPath, [...process.execArgv.filter((a) => a.includes('strip-types')), new URL('./conformance.ts', import.meta.url).pathname], {
    env: { ...process.env, HOPWAKE_OTLP_ENDPOINT: hw.url, HOPWAKE_API: hw.url, HOPWAKE_TIME_PRECISION: '1s', HOPWAKE_TENANT: 'conformance', HOPWAKE_HOP: 'hook:conformance.check' },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (b) => (stderr += b));
  const [code] = await once(child, 'exit');
  await hw.close();
  assert.notEqual(code, 0);
  assert.match(stderr, /an unknown alias was marked/);
});

const sample = '{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}';
const sampleRedacted = {
  device_id: 'SN00000042',
  owner: { email: '‹redacted›', site: 'north' },
  readings: [{ gps: '‹redacted›', w: 1200 }, { gps: '‹redacted›', w: 800 }],
  power_w: 2000,
};
const inAnHour = () => new Date(Date.now() + 3_600_000).toISOString();
const watchList = (...devices: string[]): Capture => ({
  status: 200,
  body: { redact: ['owner.email', 'readings.gps'], watches: devices.map((device) => ({ device, until: inAnHour() })) },
});

test('watching follows the capture list, with the token', async () => {
  const hw = await hopwake([], {
    status: 200,
    body: {
      redact: [],
      watches: [
        { device: 'SN00000042', until: inAnHour() },
        { device: 'SN00000043', until: new Date(Date.now() - 1000).toISOString() },
      ],
    },
  });
  const saved = process.env.HOPWAKE_TOKEN;
  process.env.HOPWAKE_TOKEN = 'secret-token';
  try {
    const h = hookFor(hw.url);
    assert.equal(h.watching('SN00000042'), false); // no list yet: nothing is watched
    await until(() => h.watching('SN00000042'));
    assert.equal(h.watching('SN00000043'), false); // its watch has ended
    assert.equal(h.watching('SN00000044'), false);
    const asked = hw.captureAuth.length;
    hw.served.capture = { status: 500, body: {} };
    await until(() => hw.captureAuth.length > asked, 8000);
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(h.watching('SN00000042'), true); // a failed fetch keeps the copy
    hw.served.capture = { status: 200, body: { redact: [], watches: [] } };
    await until(() => !h.watching('SN00000042'), 8000); // a new list replaces it
    await h.close();
  } finally {
    if (saved === undefined) delete process.env.HOPWAKE_TOKEN;
    else process.env.HOPWAKE_TOKEN = saved;
  }
  await hw.close();
  assert.ok(hw.captureAuth.every((a) => a === 'Bearer secret-token'), JSON.stringify(hw.captureAuth));
});

test('payloads go with marks of watched devices only, redacted', async () => {
  const hw = await hopwake([{ kind: 'assetId', value: '100042', device: 'SN00000042' }, { kind: 'assetId', value: '100043', device: 'SN00000043' }], watchList('SN00000042', 'dev-00042'));
  const h = hookFor(hw.url);
  await until(() => h.watching('SN00000042') && h.markTimeAlias('store', 'assetId', '100042', typ, at, sample));
  let calls = 0;
  const build = () => {
    calls++;
    return sample;
  };
  h.markTime('store', 'SN00000042', typ, at, build);
  h.markTime('store', 'SN00000043', typ, at, build); // not watched: never built
  assert.equal(h.markTimeAlias('store', 'assetId', '100043', typ, at, build), true);
  assert.equal(calls, 1);
  h.markTimeTeach('store', 'SN00000042', 'assetId', '100042', typ, at, sample);
  h.mark('store', 'dev-00042', 1, sample);
  h.markBoot('store', 'dev-00042', '7', 1, build);
  h.mark('store', 'dev-00042', 2, '[1,2]'); // not an object: not sent
  h.mark('store', 'dev-00042', 3, () => {
    throw new Error('the service failed');
  });
  h.mark('store', 'dev-00042', 4);
  h.mark('serve', 'dev-00042', 5, build);
  h.mark('serve', 'dev-00042', 5, build); // served again: not sent, not built
  assert.equal(calls, 3);
  await h.close();
  await hw.close();
  const payloads = hw.got.map((g) => g.attrs['hopwake.payload']);
  const want = [true, true, false, false, true, true, true, false, false, false, true];
  assert.equal(payloads.length, want.length);
  payloads.forEach((p, i) => {
    if (want[i]) assert.deepEqual(JSON.parse(p), sampleRedacted, `mark ${i}`);
    else assert.equal(p, undefined, `mark ${i}`);
  });
  assert.equal(hw.got[0].attrs['hopwake.device.id'], 'SN00000042'); // an alias mark: the device it resolved to
  assert.equal(hw.got[3].attrs['hopwake.device.id'], 'SN00000043');
});

test('without the journey service, no payload is sent and nothing is watched', async () => {
  const hw = await hopwake();
  const h = hookFor(hw.url, { aliases: undefined });
  let calls = 0;
  assert.equal(h.watching('SN00000042'), false);
  h.markTime('store', 'SN00000042', typ, at, () => {
    calls++;
    return sample;
  });
  h.markTime('store', 'SN00000042', typ, new Date(at.getTime() + 1), sample);
  await h.close();
  await hw.close();
  assert.equal(calls, 0);
  assert.equal(hw.captureAuth.length, 0);
  assert.deepEqual(hw.got.map((g) => g.attrs['hopwake.payload']), [undefined, undefined]);
});

test('following the lists does not keep the process alive', async () => {
  const hw = await hopwake([], watchList('SN00000042'));
  const program = `import { Hook } from ${JSON.stringify(new URL('./hopwake-hook.ts', import.meta.url).href)};
const h = new Hook({ tenant: 't', hop: 'hook:test', endpoint: ${JSON.stringify(hw.url)}, aliases: ${JSON.stringify(hw.url)} });
const end = Date.now() + 5000;
while (!h.watching('SN00000042') && Date.now() < end) await new Promise((r) => setTimeout(r, 10));
if (!h.watching('SN00000042')) process.exit(3);`;
  const child = spawn(process.execPath, [...process.execArgv.filter((a) => a.includes('strip-types')), '--input-type=module', '-e', program], { stdio: 'ignore' });
  const timer = setTimeout(() => child.kill(), 10_000);
  const [code] = await once(child, 'exit');
  clearTimeout(timer);
  await hw.close();
  assert.equal(code, 0);
});
