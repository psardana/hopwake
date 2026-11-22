# Node hook

Marks readings at hops no tap can watch from outside: an endpoint taking a
reading in, a service storing it, an API serving it. The hook follows the contract in
[docs/hooks.md](../../../docs/hooks.md).

`hopwake-hook.ts` is one file with no dependencies. Copy it into a service,
or link to it, as `reference/api` does. It runs as TypeScript directly on
Node 22.6 and later (type stripping; on by default from Node 23.6). On older
Node, compile it with `tsc` first.

## Using it

```ts
import { Hook } from './hopwake-hook.ts';

const hook = new Hook({ tenant: 'fleet', hop: 'hook:latest.stored' });

hook.mark('store', device, seq);                        // readings with a sequence number
hook.markBoot('store', device, boot, seq);              // ... and a boot counter
hook.markTime('store', device, messageType, time);      // readings known by type and time
hook.markTimeTeach('store', device, 'assetId', '100042', messageType, time);
if (!hook.markTimeAlias('serve', 'assetId', '100042', messageType, time)) {
  // Hopwake has not learned this asset ID yet; nothing was marked.
}

ingest.mark('receive', device, seq);                    // an ingest service took the reading in
ingest.mark('drop', device, seq, { reason: 'humidity_percent 140 is outside 0 to 100' });

await hook.close(); // sends what is queued, waiting at most 5 seconds
```

`time` is a `Date`, or a `bigint` of nanoseconds since the Unix epoch when
the reading's time is finer than a millisecond.

The ops are `store`, `serve`, `receive` (the service took the reading in,
such as an ingest endpoint accepting a device's request), `route` (it passed
the reading on and where it went acknowledged it) and `drop` (it refused or
lost the reading). The last argument of every mark may be `{ payload, reason }`
instead of a payload; the reason is sent only with a `drop` mark, and only
when not empty.

### Payload samples

While someone watches a device in Hopwake, a mark can carry what the service
holds of the reading: the row it stored, the response it served. Every mark
takes it as an optional last argument, as JSON text or as a function that
returns it:

```ts
hook.markTime('store', device, messageType, time, JSON.stringify(row));
hook.markTime('store', device, messageType, time, () => JSON.stringify(render(row)));
if (hook.watching(device)) { /* ... */ }
```

The hook sends it only while the device is watched, after blanking the
fields the project's redact list names; a function is called only then, and
an exception it throws is ignored (the mark goes without a payload). For
`markTimeAlias` the device is the one the alias resolves to. Payloads that
are not JSON objects, or are larger than 16 KB once redacted, are not sent.
The hook reads the capture list from `aliases` (`HOPWAKE_API`) every 5
seconds; without it no payload is sent.

Marks return at once and never throw. They wait in a queue and are sent at
least once a second. When Hopwake cannot be reached, they are dropped. The
only error the hook raises is a missing tenant or hop in the constructor.

## Settings

| Setting | Environment | Default |
| --- | --- | --- |
| `tenant` | `HOPWAKE_TENANT` | required |
| `hop` | | required |
| `endpoint` | `HOPWAKE_OTLP_ENDPOINT` | `http://localhost:4318` |
| `service` | | the hop |
| `timePrecision`, milliseconds or a duration (`'1s'`, `'500ms'`) | `HOPWAKE_TIME_PRECISION` | none: the time as given |
| `aliases`, the journey service's base URL, for aliases and the capture list | `HOPWAKE_API` | none: `markTimeAlias` always returns `false`, and no payload is sent |
| token, sent with every mark and list fetch | `HOPWAKE_TOKEN` | none |
| `maxQueue` | | 50,000 |

A setting given in code wins over the environment. `timePrecision` must
match the rules file's `time_precision`, or time marks get journey IDs the
taps do not.

The module also exports `journeyId`, `timeJourneyId`, `formatTime`,
`formatAlias`, `parseDuration` and `preparePayload`.

## Checking it

From the repository root:

```sh
node --experimental-strip-types --test pkg/hook/node/hopwake-hook.test.ts

go build -o bin/hookcheck ./cmd/hookcheck
bin/hookcheck -service conformance-node -- node --experimental-strip-types pkg/hook/node/conformance.ts
```

The tests compute every vector in `pkg/hook/testdata/vectors.json`, the
prepared payloads included.
`hookcheck` runs `conformance.ts` and checks the spans it sends.
