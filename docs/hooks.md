# Hooks

A tap watches MQTT and Kafka from the outside. Some hops cannot be watched
that way: an HTTP or CoAP endpoint that devices post readings to, a service
writing a reading to a database, an API serving it, a dashboard API passing
it on. At those hops the service marks the reading itself
with a **hook**.

A hook sends the same hop events a tap does, keyed by the same journey ID, so
the journey view puts them on the same reading. Hooks exist for:

| Language | Where | Notes |
| --- | --- | --- |
| Go | `pkg/hook` | |
| Java (and Kotlin) | `pkg/hook/java` | plain library, plus a Spring Boot starter |
| Python | `pkg/hook/python` | standard library only |
| .NET | `pkg/hook/dotnet` | no dependencies beyond the base library |
| Rust | `pkg/hook/rust` | |
| Node | `pkg/hook/node` | |
| C and C++ (devices) | `pkg/hook/c` | marks go over the device's own MQTT link, through the tap; see [Device marks](#device-marks) |

Every hook follows the contract below. The shared test vectors
(`pkg/hook/testdata/vectors.json`) and the wire check (`cmd/hookcheck`)
make sure they do.

## Using a hook

A hook is made for one hop, then marks readings as they pass:

```
hook = Hook(tenant: "fleet", hop: "hook:latest.stored")
hook.mark(store, device, seq)                     # readings with a sequence number
hook.markTime(store, device, messageType, time)   # readings known by type and time
hook.markTimeTeach(store, device, "assetId", "100042", messageType, time)
hook.markTimeAlias(serve, "assetId", "100042", messageType, time)
hook.mark(drop, device, seq, reason: "humidity_percent 140 is outside 0 to 100")
hook.close()
```

- `hop` must match a hook source in the rules file: `hook:` and its `match`.
- `op` is one of:
  - `store`: the service kept the reading;
  - `serve`: it handed the reading to someone;
  - `receive`: it took the reading in, such as an ingest service accepting a
    device's request. Kafka marks use it too, for a record a service consumed;
  - `route`: it passed the reading on, and where it went acknowledged it,
    such as a worker whose publish a stream confirmed, or a Kafka record sent;
  - `drop`: it refused or lost the reading, with a reason.
- A `drop` mark takes an optional reason: why the reading stopped here, such
  as `humidity_percent 140 is outside 0 to 100`. Hopwake shows it on the
  journey. Marks of other ops never carry a reason, even when given one.
- `markBoot` is `mark` for sources with a boot counter.
- `markTime` is for readings without a sequence number. They are known by
  device, message type and the time the device gave them, exactly as a tap
  finds them (`time_field` in the rules file).
- `markTimeTeach` is for the hop that knows both the device and another name
  it goes by further down, such as the asset ID a store keys it by. Hopwake
  learns the pair from this mark.
- `markTimeAlias` is for hops that know only that other name. The hook looks
  the device up in the pairs Hopwake learned. When the pair is not known yet,
  the call says so (an error, `false` or an exception, as the language does
  it) and sends nothing. The service carries on; the mark is simply missing.
- `close` sends what is queued.

### Payload samples

While someone watches a device, a mark can carry what the service holds of
the reading at that hop, so the mapping page can propose how the service's
fields follow from the hop before. Every mark call takes an
optional payload: JSON text of the row the service stored, the response it
served. In Go:

```go
hk.MarkTime(ctx, hook.Store, device, messageType, at, hook.WithPayload(rowJSON))
hk.MarkTime(ctx, hook.Store, device, messageType, at, hook.WithPayloadFunc(func() []byte { return render(row) }))
if hk.Watching(device) { ... }
```

- The hook sends the payload only while the device is watched, and only
  after blanking the fields the project's `redact` list names. For any other
  device it is ignored, and a payload given as a function is never built.
- `watching(device)` says whether a mark for the device would carry it now,
  for services that would rather not build the payload otherwise.
- For an alias mark, the device is the one the alias resolved to.
- Payloads that are not JSON objects, or that are larger than 16 KB once
  redacted, are not sent.
- Without `HOPWAKE_API`, or before the hook has read the capture list, no
  payload is sent.

### Aggregated outputs

A job that aggregates readings (hourly or daily totals, medians per site) marks each output it makes with what went in. In Go, Java and Python so far. In Go:

```go
hk.MarkWindow(ctx, hook.Window{
    Op: "delta", Key: "100046", Start: day, End: day.AddDate(0, 0, 1),
    InputHop: "hook:series.stored", Inputs: 276, Devices: []string{"assetId:100046"},
    Output: `{"houseConsumptionKwh": 4.2}`,
})
```

- `Devices` may name devices by an alias the job knows them by; Hopwake resolves it.
- Mark a window again when late readings change it; the newest mark counts, and Hopwake shows that it was made again.
- For a window with one device, Hopwake compares `Inputs` with what the device should have sent, from its kind's cadence on the channel through `InputHop` (see "Device kinds" in `rules.md`), and flags outputs built from less than 90% of them (`short` in `GET /api/windows`). A key's first window is not judged: its device or the job began partway through it.
- `reference/slicer` is a job that does this: daily counter totals per key from a table of stored readings.

### Configuration

| Setting | Environment | Default |
| --- | --- | --- |
| tenant | `HOPWAKE_TENANT` | required |
| hop | | required |
| endpoint, Hopwake's OTLP/HTTP address | `HOPWAKE_OTLP_ENDPOINT` | `http://localhost:4318` |
| service, the `service.name` on the spans | | the hop name |
| time precision, as `time_precision` in the rules file | `HOPWAKE_TIME_PRECISION` (`1s`, `500ms`, `1m`) | none: the time as given |
| aliases and capture list, the journey service's base URL | `HOPWAKE_API` | none: `markTimeAlias` always says unknown, and no payload is sent |
| token, a machine token with the `writer` and `tap` roles for the project ([access.md](access.md)), sent with every mark, alias look-up and capture list fetch | `HOPWAKE_TOKEN` | none: a Hopwake that requires tokens refuses the marks and the alias list |

A setting given in code wins over the environment.

## The contract

### Journey IDs

A journey ID is the first 16 bytes of a SHA-256, written as 32 lowercase hex
characters. The hash is fed **fields**: each one is its UTF-8 bytes, preceded
by their length as 4 bytes, big-endian.

For a reading with a sequence number:

1. the field `hopwake/journey/v1`
2. the field *tenant*
3. the field *device*
4. only when there is a boot: the field `boot:` + *boot*
5. the sequence number as 8 bytes, big-endian, unsigned, without a length

For a reading known by its time:

1. the field `hopwake/journey/time/v1`
2. the field *tenant*
3. the field *device*
4. the field `type:` + *message type* (the type may be empty)
5. the field `time:` + *the formatted time*

If all 16 bytes are zero, the last one becomes 1.

### Times

The reading's time is first rounded **down** to the time precision, counted
from the Unix epoch. A precision must divide one second evenly, or be a whole
number of seconds that divides a day evenly. (The Go code counts from the
year 1; for these precisions the two give the same result, for others they
would not.) An unreadable `HOPWAKE_TIME_PRECISION` is ignored.

It is then written in UTC as `YYYY-MM-DDThh:mm:ss`, followed by a fraction
of up to nine digits without trailing zeros (none when it is zero), then `Z`:

| Time | Written |
| --- | --- |
| 10:00:00.000 | `2026-11-18T10:00:00Z` |
| 10:00:00.500 | `2026-11-18T10:00:00.5Z` |
| 10:00:00.120 | `2026-11-18T10:00:00.12Z` |
| 10:00:00.123456789 | `2026-11-18T10:00:00.123456789Z` |

Languages whose time type is less precise than nanoseconds simply cannot
produce the finer vectors; they skip them.

### Aliases

An alias travels as `kind:value`, for example `assetId:100042`.

The alias list is `GET {aliases}/api/aliases`, a JSON array of
`{"kind": "assetId", "value": "100042", "device": "SN00000042"}`. A hook
fetches it when it starts and every 5 seconds after, replacing its copy
each time. A failed fetch keeps the copy it has.

### Payload samples

The capture list is `GET {aliases}/api/capture`:

```json
{"redact": ["owner.email", "readings.gps"], "watches": [{"device": "SN00000042", "until": "2026-11-20T15:00:00Z"}]}
```

A hook fetches it with its token when it starts and every 5 seconds after,
replacing its copy each time; a failed fetch keeps the copy it has. A device
is watched while its `until` is later than now. The journey service answers
the capture, watch and alias lists from a copy at most 2 seconds old, so a
fleet of many instances polling costs one query per list every 2 seconds; a
watch started or stopped clears the copy, so it shows at the next poll. Before the first list
arrives, nothing is watched. A list that cannot be read whole (no `redact`
array, a field of the wrong type, an unreadable `until`) counts as a failed
fetch.

A payload given to a mark of a watched device is prepared like this:

1. Parse it as JSON. Anything but an object is dropped.
2. For each `redact` entry, split it at dots and walk the object: at the
   last part, replace the value (whatever it is) with the string
   `‹redacted›`; before it, go into an object, or into each object directly
   inside an array (other array elements are left alone). A part that is
   not there ends the walk.
3. Write it as compact JSON. If that is more than 16,384 bytes of UTF-8,
   drop it.

The result is the attribute `hopwake.payload`. Key order and escaping are
free: the shared vectors (`redact`) are compared as JSON. So a payload within
a few bytes of the limit may be sent by one hook and left out by another;
that is accepted. Numbers a 64-bit float cannot hold, and payloads a
language's parser refuses (very deep nesting), are dropped.

A `serve` mark goes only once per reading, and its payload with it: a
reading served before its device was watched gets no sample later.

### On the wire

Marks are OTLP/HTTP trace exports, `POST {endpoint}/v1/traces`, as protobuf
or as JSON. In JSON, trace and span IDs are hex and 64-bit integers are
strings.

Each mark is one span:

| Field | Value |
| --- | --- |
| trace ID | the journey ID |
| span ID | 8 random bytes, not all zero |
| parent | none |
| name | `hop ` + hop |
| kind | consumer (5) |
| start, end | both the time of the mark (now, not the reading's time) |
| resource `service.name` | the service |

Attributes:

| Attribute | Value |
| --- | --- |
| `hopwake.schema` | `hop/v1` |
| `hopwake.tenant` | tenant |
| `hopwake.device.id` | device (for an alias mark, the device it resolved to) |
| `hopwake.seq` | sequence number as an integer; 0 for time marks. OTLP integers are signed 64-bit, so a sequence number of 2^63 or more arrives negative; the journey ID always uses the full unsigned value |
| `hopwake.journey.id` | the journey ID again |
| `hopwake.hop` | hop |
| `hopwake.op` | `store`, `serve`, `receive`, `route` or `drop` |
| `hopwake.correlation` | `derived` |
| `messaging.system` | `hook` |
| `hopwake.message.type` | time marks only: the message type, when not empty |
| `hopwake.device.alias` | teach and alias marks only: `kind:value` |
| `hopwake.payload` | watched devices only, when the mark was given a payload: the prepared payload |
| `hopwake.reason` | drop marks only, when a reason is given: why |

`hopwake.payload.bytes` (0) and `messaging.destination.name` (empty) may be
sent; they are ignored for hooks.

### Behaviour

- **Never in the way.** A mark returns at once. Marks wait in a bounded
  queue of at least 10,000 and are sent in batches at least once a second.
  When the queue is full, new marks are dropped; a service that marks many
  readings at once, such as a job that checks a store every minute, needs a
  queue larger than one batch (in Java, `HookConfig.queueSize`, 50,000 by
  default). A send that fails or takes
  longer than 3 seconds is given up on. Nothing a hook does throws into the
  service, apart from a missing tenant or hop when the hook is made.
- **Served once.** A `serve` mark is sent only the first time for a journey
  ID, however often the reading is asked for. The hook remembers up to
  100,000 served journey IDs, then forgets them all and starts again.
  Marks of every other op are always sent.
- **Close** sends what is queued, waiting at most a few seconds.

## Checking a hook

Two checks, both run by `scripts/check-hooks.sh`:

1. **Test vectors.** Each hook's unit tests read
   `pkg/hook/testdata/vectors.json` and compute every journey ID, formatted
   time, alias and prepared payload in it. The file is written by the Go tests
   (`go test ./pkg/hook -run TestVectors -update`), so it changes only with
   the Go code that defines journey IDs.
2. **The wire check.** `cmd/hookcheck` stands in for Hopwake. It runs a
   hook's conformance program with `HOPWAKE_OTLP_ENDPOINT`, `HOPWAKE_API`,
   `HOPWAKE_TIME_PRECISION=1s`, `HOPWAKE_TENANT=conformance` and
   `HOPWAKE_HOP=hook:conformance.check` set, then compares the spans that
   arrived with the script below. Anything missing, extra or different fails,
   as does `hopwake.reason` on any mark but step 11's.
   Its capture list watches `SN00000042` and redacts `owner.email` and
   `readings.gps`.

### The conformance script

Each hook has a small program that does exactly this, with service name
`conformance-<language>`:

1. `mark(store, "dev-00042", 1683)`
2. `markBoot(store, "dev-00042", "7", 12)`
3. `mark(serve, "dev-00042", 1683)`
4. `mark(serve, "dev-00042", 1683)` again: must not be sent
5. `markTime(store, "SN00000042", "telemetry.measurements.Measurement", 2026-11-18T10:00:00.750Z)`
6. `markTimeTeach(store, "SN00000042", "assetId", "100042", same type, same time)`
7. `markTimeAlias(serve, "assetId", "100042", same type, same time)`, retried
   until the alias list has arrived (up to 15 seconds)
8. `markTimeAlias(serve, "assetId", "999999", same type, same time)` must
   say unknown and send nothing; the program fails if it does not
9. Wait until `watching("SN00000042")` (up to 15 seconds); `watching("SN00000043")`
   must be false. Then, at 2026-11-18T10:00:01.250Z:
   - `markTime(store, "SN00000042", same type, that time, payload)` with the
     payload `{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}`:
     sent with it redacted;
   - `markTime(store, "SN00000043", same type, that time, payload)`, the
     payload given as a function where the hook takes one, which must not be
     called: sent without a payload.
10. `mark(receive, "dev-00042", 1684)` with the reason `not sent`: sent
    without `hopwake.reason`
11. `mark(drop, "dev-00042", 1685)` with the reason
    `humidity_percent 140 is outside 0 to 100`: sent with it as `hopwake.reason`
12. `mark(route, "dev-00042", 1686)`
13. Hooks that mark aggregated outputs (Go, Java, Python so far; `hookcheck
   -windows`): `markWindow(op "delta", key "100042", 2026-11-18T00:00:00Z to
   2026-11-19T00:00:00Z, input hop "hook:series.stored", 276 inputs, devices
   ["assetId:100042"], output {"total_kwh":4.2})`
14. `close()`

## Device marks

Devices rarely have spare memory for an OTLP exporter, and often no HTTP
client at all. They do have an MQTT connection. So a device marks its own
sends with a small message on its own MQTT topic, and the tap turns it into
a hop event, deriving the journey ID itself. The C hook (`pkg/hook/c`)
builds these messages and keeps them while the device is offline. The
message and the rules for it are described in
[rules.md](rules.md#device-marks).
