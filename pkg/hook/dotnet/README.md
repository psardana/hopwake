# Hopwake hook for .NET

Lets a .NET service say that it took in, stored, served, passed on or dropped
a reading, for hops no tap can watch from outside: an ingest endpoint, a
database write, an API response, a proxy. It
follows the contract in [docs/hooks.md](../../../docs/hooks.md) and needs
nothing beyond the base library.

The library targets net8.0 and net10.0.

## Use

Reference `src/Hopwake.Hook/Hopwake.Hook.csproj`, then make one hook per hop:

```csharp
using Hopwake;

await using var stored = new Hook(new HookOptions { Tenant = "fleet", Hop = "hook:latest.stored" });

stored.Mark(HopOp.Store, device, seq);                  // readings with a sequence number
stored.MarkBoot(HopOp.Store, device, boot, seq);        // ... and a boot counter
stored.MarkTime(HopOp.Store, device, messageType, at);  // readings known by type and time
stored.MarkTimeTeach(HopOp.Store, device, "assetId", "100042", messageType, at);

// At a hop that knows only the other name:
if (!served.MarkTimeAlias(HopOp.Serve, "assetId", "100042", messageType, at))
{
    // Hopwake has not learned this alias yet; nothing was sent.
}

// An ingest endpoint that took a reading in, and one it refused, with the reason:
ingest.Mark(HopOp.Receive, device, seq);
ingest.Mark(HopOp.Drop, device, seq, reason: "humidity_percent 140 is outside 0 to 100");
```

- The ops are `Store`, `Serve`, `Receive` (the service took the reading in,
  such as an ingest endpoint accepting a device's request), `Route` (it passed
  the reading on and where it went acknowledged it) and `Drop` (it refused or
  lost the reading). Every mark takes an optional `reason:`; it is sent only
  with a `Drop` mark, and only when not empty.
- `Hop` must match a hook source in the rules file (`hook:` and its `match`).
- Marks return at once. They are queued (up to 65,536, then dropped) and sent
  in the background at least once a second, as OTLP/JSON to
  `{Endpoint}/v1/traces`. A send that fails or takes over 3 seconds is given up.
- A `Serve` mark is sent only the first time for a reading.
- `Dispose` or `DisposeAsync` sends what is queued, waiting at most 5 seconds.
  `FlushAsync` sends what is queued now.
- Only a missing tenant or hop throws, from the constructor.

### Payload samples

While someone watches a device in Hopwake, a mark can carry what the service
holds of the reading at that hop. Every mark method has two more
overloads, taking the payload as JSON text or as a function that builds it:

```csharp
served.MarkTime(HopOp.Serve, device, messageType, at, rowJson);
served.MarkTime(HopOp.Serve, device, messageType, at, () => Render(row));
if (served.Watching(device)) { ... }
```

- The hook follows the capture list, `GET {Aliases}/api/capture`, every 5
  seconds with the hook's token. Before the first list arrives, and without
  `HOPWAKE_API`, nothing is watched.
- The payload is sent only while the device is watched; a function is
  called only then, and if it throws, the mark goes without a payload.
- It is sent as `hopwake.payload` with the project's `redact` fields set to
  `‹redacted›`; anything but a JSON object, or more than 16 KB once
  redacted, is not sent.
- For `MarkTimeAlias`, the device is the one the alias resolves to.

Settings left null come from the environment:

| Option | Environment | Default |
| --- | --- | --- |
| `Tenant` | `HOPWAKE_TENANT` | required |
| `Hop` | | required |
| `Endpoint` | `HOPWAKE_OTLP_ENDPOINT` | `http://localhost:4318` |
| `Service` | | the hop name |
| `TimePrecision` | `HOPWAKE_TIME_PRECISION` (`1s`, `500ms`, `1m`) | none |
| `Aliases` | `HOPWAKE_API` | none: `MarkTimeAlias` always returns false and no payload is sent |
| `Token` | `HOPWAKE_TOKEN` | none: sent as a bearer token with marks and the alias and capture lists |

`TimePrecision` must match `time_precision` in the rules file.
`TimeSpan.Zero` means none, whatever the environment says.

The building blocks are public too: `JourneyId.Seq`, `JourneyId.Time`,
`HopTime.Format` (with an overload taking Unix nanoseconds, for times finer
than `DateTimeOffset`'s 100 ns), `Alias.Format` and `Durations.Parse`.

### Kafka headers

`KafkaHeaders.Get` reads a header without depending on a Kafka client. With
Confluent.Kafka:

```csharp
var pairs = result.Message.Headers.Select(h => KeyValuePair.Create(h.Key, h.GetValueBytes()));
var seq = ulong.Parse(KafkaHeaders.Get(pairs, "seq") ?? "0");
```

It returns the first header with the name, as UTF-8 text, as the tap does,
or null when there is none.

## Test

```sh
cd pkg/hook/dotnet
dotnet test
```

The tests compute every vector in `pkg/hook/testdata/vectors.json` and check
the hook's behaviour against a local stand-in for Hopwake.

The wire check runs the conformance program under `cmd/hookcheck`, from the
repository root:

```sh
go build -o bin/hookcheck ./cmd/hookcheck
dotnet build -c Release pkg/hook/dotnet/conformance/Hopwake.Hook.Conformance
bin/hookcheck -service conformance-dotnet -- \
  dotnet pkg/hook/dotnet/conformance/Hopwake.Hook.Conformance/bin/Release/net10.0/Hopwake.Hook.Conformance.dll
```

The tests and the conformance program target net10.0.
