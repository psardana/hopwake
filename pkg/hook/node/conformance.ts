// The hook conformance script (docs/hooks.md) with the Node hook. Run it
// under hookcheck, from the repository root:
//
//   go build -o bin/hookcheck ./cmd/hookcheck
//   bin/hookcheck -service conformance-node -- node --experimental-strip-types pkg/hook/node/conformance.ts
import { Hook } from './hopwake-hook.ts';

function fail(why: string): never {
  console.error(`conformance: ${why}`);
  process.exit(1);
}

const h = new Hook({ tenant: process.env.HOPWAKE_TENANT, hop: process.env.HOPWAKE_HOP ?? '', service: 'conformance-node' });
const at = new Date('2026-11-18T10:00:00.750Z');
const typ = 'telemetry.measurements.Measurement';

h.mark('store', 'dev-00042', 1683);
h.markBoot('store', 'dev-00042', '7', 12);
h.mark('serve', 'dev-00042', 1683);
h.mark('serve', 'dev-00042', 1683); // the same reading served again: not sent
h.markTime('store', 'SN00000042', typ, at);
h.markTimeTeach('store', 'SN00000042', 'assetId', '100042', typ, at);
// The alias list arrives shortly after the hook starts.
const deadline = Date.now() + 15_000;
while (!h.markTimeAlias('serve', 'assetId', '100042', typ, at)) {
  if (Date.now() > deadline) fail('assetId 100042 never became known');
  await new Promise((r) => setTimeout(r, 100));
}
if (h.markTimeAlias('serve', 'assetId', '999999', typ, at)) fail('an unknown alias was marked');

// Payload samples: the capture list watches SN00000042 and arrives shortly
// after the hook starts.
const watchDeadline = Date.now() + 15_000;
while (!h.watching('SN00000042')) {
  if (Date.now() > watchDeadline) fail('SN00000042 was never watched');
  await new Promise((r) => setTimeout(r, 100));
}
if (h.watching('SN00000043')) fail('SN00000043 is watched');
const sampledAt = new Date('2026-11-18T10:00:01.250Z');
const payload = '{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}';
h.markTime('store', 'SN00000042', typ, sampledAt, payload);
h.markTime('store', 'SN00000043', typ, sampledAt, () => fail('the payload of a device nobody watches was built'));
// A reason goes only with a drop mark.
h.mark('receive', 'dev-00042', 1684, { reason: 'not sent' });
h.mark('drop', 'dev-00042', 1685, { reason: 'humidity_percent 140 is outside 0 to 100' });
h.mark('route', 'dev-00042', 1686);
await h.close();
