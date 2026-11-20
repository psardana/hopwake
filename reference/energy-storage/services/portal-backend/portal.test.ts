import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Served, cleanPath, parseTime, pointJSON, powerJSON, queryGet, readPoints, redirectBody, route, upstreamURL } from './portal.ts';

const API = 'http://measurement-api:8081';

test('routes the power path and nothing else', () => {
  assert.deepEqual(route('GET', '/api/portal/monitoring/100032/power?minutes=10'), { kind: 'power', systemId: '100032', rawQuery: 'minutes=10' });
  assert.deepEqual(route('HEAD', '/api/portal/monitoring/100032/power'), { kind: 'power', systemId: '100032', rawQuery: '' });
  assert.deepEqual(route('GET', '/api/portal/monitoring/a%2Fb/power'), { kind: 'power', systemId: 'a/b', rawQuery: '' });
  assert.deepEqual(route('GET', '/api/port%61l/monitoring/1/power'), { kind: 'power', systemId: '1', rawQuery: '' });
  assert.deepEqual(route('GET', 'http://portal:8083/api/portal/monitoring/7/power'), { kind: 'power', systemId: '7', rawQuery: '' });
  assert.deepEqual(route('POST', '/api/portal/monitoring/100032/power'), { kind: 'not-allowed' });
  assert.deepEqual(route('GET', '/api/portal/monitoring/100032/power/'), { kind: 'not-found' });
  assert.deepEqual(route('GET', '/api/portal/monitoring/100032'), { kind: 'not-found' });
  assert.deepEqual(route('GET', '/'), { kind: 'not-found' });
  assert.deepEqual(route('GET', '/api/portal/monitoring/%zz/power'), { kind: 'bad-request' });
});

test('redirects unclean paths as ServeMux does', () => {
  assert.equal(cleanPath('/a//b/./c/../d/'), '/a/b/d/');
  assert.equal(cleanPath('/..'), '/');
  assert.deepEqual(route('GET', '/api//portal/monitoring/1/power?minutes=3'), { kind: 'redirect', location: '/api/portal/monitoring/1/power?minutes=3' });
  assert.deepEqual(route('DELETE', '/api/portal/monitoring/x/../1/power'), { kind: 'redirect', location: '/api/portal/monitoring/1/power' });
  assert.equal(redirectBody('/a?b=1&c=2'), '<a href="/a?b=1&amp;c=2">Temporary Redirect</a>.\n\n');
});

test('reads the query as Go does', () => {
  assert.equal(queryGet('minutes=10', 'minutes'), '10');
  assert.equal(queryGet('minutes=1+2&minutes=3', 'minutes'), '1 2');
  assert.equal(queryGet('minutes=%zz&minutes=7', 'minutes'), '7');
  assert.equal(queryGet('minutes=4;x=1', 'minutes'), '');
  assert.equal(queryGet('other=1', 'minutes'), '');
});

test('builds the measurement API URL', () => {
  assert.deepEqual(upstreamURL(API, '100032', '5'), { url: `${API}/v1/systems/100032/measurements/raw?minutes=5` });
  assert.deepEqual(upstreamURL(API, 'a\tb', '5'), { error: 'unavailable' });
  assert.deepEqual(upstreamURL(API, 'a%zz', '5'), { error: 'unavailable' });
  assert.deepEqual(upstreamURL(API, '1', '1 2'), { error: 'error' });
});

test('reads times as Go does and writes them back as Go does', () => {
  assert.deepEqual(parseTime('2026-11-18T10:00:00Z'), { ns: 1_794_996_000_000_000_000n, time: '2026-11-18T10:00:00Z' });
  assert.deepEqual(parseTime('2026-11-18T10:00:00.120000Z')?.time, '2026-11-18T10:00:00.12Z');
  assert.deepEqual(parseTime('2026-11-18T11:00:00.1234567891+01:00'), { ns: 1_794_996_000_123_456_789n, time: '2026-11-18T11:00:00.123456789+01:00' });
  assert.equal(parseTime('2026-11-18T10:00:00-00:00')?.time, '2026-11-18T10:00:00Z');
  assert.equal(parseTime('2024-02-29T00:00:00Z')?.time, '2024-02-29T00:00:00Z');
  for (const bad of ['2026-02-29T00:00:00Z', '2026-11-18t10:00:00Z', '2026-11-18T10:00:00z', '2026-11-18T10:00:00', '2026-11-18T24:00:00Z', '2026-11-18T10:00:00.Z', '2026-11-18T10:00:00,5Z', '2026-11-18T10:00:00+24:00']) {
    assert.equal(parseTime(bad), null, bad);
  }
});

test('shapes the measurement API answer into power figures', () => {
  const body = JSON.stringify([
    { systemId: '100032', time: '2026-11-18T10:00:01Z', data: { house_kwh: 0.42, pv_kwh: 1.5, soc_percent: 81, gridKwh: 3 } },
    { systemId: '100032', time: '2026-11-18T10:00:00.5Z', data: { HOUSE_KWH: 1e-7, soc_percent: null } },
    { time: '2026-11-18T10:00:00Z' },
    null,
  ]);
  const points = readPoints(body);
  assert.ok(points);
  assert.equal(
    powerJSON(points),
    '[{"time":"2026-11-18T10:00:01Z","consumptionKwh":0.42,"generationKwh":1.5,"batteryPercent":81},' +
      '{"time":"2026-11-18T10:00:00.5Z","consumptionKwh":1e-7,"generationKwh":0,"batteryPercent":0},' +
      '{"time":"2026-11-18T10:00:00Z","consumptionKwh":0,"generationKwh":0,"batteryPercent":0},' +
      '{"time":"0001-01-01T00:00:00Z","consumptionKwh":0,"generationKwh":0,"batteryPercent":0}]\n',
  );
  assert.equal(powerJSON(readPoints('[]')!), '[]\n');
  assert.equal(powerJSON(readPoints('null')!), '[]\n');
  assert.equal(powerJSON(readPoints('[{"data":{"house_kwh":-0}}]')!), '[{"time":"0001-01-01T00:00:00Z","consumptionKwh":-0,"generationKwh":0,"batteryPercent":0}]\n');
});

test('refuses what Go cannot decode', () => {
  for (const bad of [
    '',
    '{}',
    '[1]',
    '[{"time":5}]',
    '[{"time":"yesterday"}]',
    '[{"data":[]}]',
    '[{"data":{"soc_percent":"80"}}]',
    '[{"data":{"soc_percent":1e400}}]',
    '﻿[]',
    '[] x',
  ]) {
    assert.equal(readPoints(bad), null, bad);
  }
});

class FakeHook {
  known = new Set<string>();
  marks: string[] = [];
  payloads: ((() => string) | undefined)[] = [];
  calls = 0;
  markTimeAlias(op: 'serve', kind: string, value: string, messageType: string, at: bigint, payload?: () => string): boolean {
    this.calls++;
    this.payloads.push(payload);
    if (!this.known.has(`${kind}:${value}`)) return false;
    this.marks.push(`${op} ${kind}:${value} ${messageType} ${at}`);
    return true;
  }
}

test('marks each reading served once', () => {
  const hook = new FakeHook();
  hook.known.add('systemId:100032');
  const served = new Served(hook);
  served.markAlias('systemId', '100032', 'energy.measurements.Measurement', 1n);
  served.markAlias('systemId', '100032', 'energy.measurements.Measurement', 1n);
  served.markAlias('systemId', '100032', 'energy.measurements.Measurement', 2n);
  assert.deepEqual(hook.marks, ['serve systemId:100032 energy.measurements.Measurement 1', 'serve systemId:100032 energy.measurements.Measurement 2']);
  assert.equal(hook.calls, 2);
});

test('tries a reading again while its alias is unknown', () => {
  const hook = new FakeHook();
  const served = new Served(hook);
  served.markAlias('systemId', '100046', 'T', 1n);
  served.markAlias('systemId', '100046', 'T', 1n);
  assert.equal(hook.calls, 2);
  assert.deepEqual(hook.marks, []);
  hook.known.add('systemId:100046');
  served.markAlias('systemId', '100046', 'T', 1n);
  served.markAlias('systemId', '100046', 'T', 1n);
  assert.equal(hook.calls, 3);
  assert.deepEqual(hook.marks, ['serve systemId:100046 T 1']);
});

test('hands the hook what it served for the reading, built only when asked', () => {
  const hook = new FakeHook();
  hook.known.add('systemId:100032');
  const served = new Served(hook);
  const [point] = readPoints('[{"time":"2026-11-18T10:00:01Z","data":{"house_kwh":0.42,"pv_kwh":1.5,"soc_percent":81}}]')!;
  let built = 0;
  served.markAlias('systemId', '100032', 'T', point.ns, () => {
    built++;
    return pointJSON(point);
  });
  assert.equal(built, 0);
  const payload = hook.payloads[0];
  assert.ok(payload);
  assert.deepEqual(JSON.parse(payload()), { time: '2026-11-18T10:00:01Z', consumptionKwh: 0.42, generationKwh: 1.5, batteryPercent: 81 });
  assert.equal(built, 1);
  assert.equal(powerJSON([point]), `[${payload()}]\n`); // the very item served
});

test('marks nothing without a hook', () => {
  new Served(null).markAlias('systemId', '1', 'T', 1n);
});
