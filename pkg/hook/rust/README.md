# hopwake-hook for Rust

Marks readings at hops no tap can watch from outside: an ingest endpoint
taking a reading in, a service writing it to a database, an API serving it,
a proxy passing it on. Each mark
is sent to Hopwake as a hop event, keyed by the same journey ID a tap
derives. The contract every hook follows is in [docs/hooks.md](../../../docs/hooks.md).

## Use

The crate is not on crates.io. Depend on it by path or git:

```toml
[dependencies]
hopwake-hook = { path = "../hopwake/pkg/hook/rust" }
```

Make one hook per hop and mark readings as they pass:

```rust
use std::time::SystemTime;
use hopwake_hook::{Config, Hook, Op};

let hook = Hook::new(Config {
    tenant: Some("fleet".into()),
    hop: "hook:latest.stored".into(),
    ..Config::default()
})?;

hook.mark(Op::Store, "dev-00042", 1683);                 // readings with a sequence number
hook.mark_boot(Op::Store, "dev-00042", "7", 12);         // ... and a boot counter
hook.mark_time(Op::Store, "SN00000042", "telemetry.measurements.Measurement", at);
hook.mark_time_teach(Op::Store, "SN00000042", "assetId", "100042", "telemetry.measurements.Measurement", at);
if hook.mark_time_alias(Op::Serve, "assetId", "100042", "telemetry.measurements.Measurement", at).is_err() {
    // Hopwake has not learned this alias yet; nothing was sent.
}
hook.flush(); // dropping the hook flushes too
```

The ops are `Op::Store`, `Op::Serve`, `Op::Receive` (the service took the
reading in, such as an ingest endpoint accepting a device's request),
`Op::Route` (it passed the reading on and where it went acknowledged it) and
`Op::Drop` (it refused or lost the reading). Every mark has a `*_with` twin
taking `MarkOptions`: a payload, and a reason sent only with an `Op::Drop`
mark, and only when not empty:

```rust
use hopwake_hook::MarkOptions;

ingest.mark(Op::Receive, "dev-00042", 1684);
ingest.mark_with(Op::Drop, "dev-00042", 1685,
    MarkOptions::new().reason("humidity_percent 140 is outside 0 to 100"));
```

`Hook` is `Send + Sync`; share it between threads with an `Arc`.

### Payload samples

While someone watches a device in Hopwake, a mark can carry what the service
holds of the reading at its hop: the row it stored, the response it served. Every mark has a `*_with_payload` twin taking one more argument,
the payload as JSON text (`&str`, `String`, `&[u8]`, `Vec<u8>`) or as
`Payload::lazy(closure)`, which is called only when the device is watched:

```rust
use hopwake_hook::Payload;

hook.mark_time_with_payload(Op::Store, "SN00000042", "telemetry.measurements.Measurement", at, row_json.as_str());
hook.mark_time_with_payload(Op::Store, "SN00000042", "telemetry.measurements.Measurement", at,
    Payload::lazy(|| serde_json::to_string(&row).unwrap_or_default()));
let _ = hook.mark_time_alias_with_payload(Op::Serve, "assetId", "100042", "telemetry.measurements.Measurement", at,
    Payload::lazy(|| render(&item)));
if hook.watching("SN00000042") { /* a mark would carry its payload now */ }
```

The hook follows Hopwake's capture list (`HOPWAKE_API` + `/api/capture`,
every 5 seconds, with `HOPWAKE_TOKEN`). For a watched device it blanks the
fields the project's `redact` list names and sends the result as
`hopwake.payload`; payloads that are not JSON objects, or larger than 16 KB
once redacted, are not sent. For any other device the payload is ignored.
For an alias mark, the device is the one the alias resolved to. Without
`HOPWAKE_API`, or before the first list arrives, nothing is watched.
`prepare_payload` is the preparation on its own.

Marks never block and never panic. They wait in a queue of 10,000 and a
background thread sends them as OTLP/JSON at least once a second. When the
queue is full, new marks are dropped; a send that fails or takes longer than
3 seconds is given up on. A `serve` mark is sent only the first time for a
reading. Dropping the hook sends what is queued, waiting at most 4 seconds.

### Configuration

A setting left `None` (or empty) is read from the environment, then from
the default. `Config::from_env(hop)` reads them all from the environment.

| Field | Environment | Default |
| --- | --- | --- |
| `tenant` | `HOPWAKE_TENANT` | required |
| `hop` | | required |
| `endpoint` | `HOPWAKE_OTLP_ENDPOINT` | `http://localhost:4318` |
| `service` | | the hop name |
| `time_precision` | `HOPWAKE_TIME_PRECISION` (`1s`, `500ms`, `1m`) | none: the time as given |
| `aliases` | `HOPWAKE_API` | none: `mark_time_alias` always says unknown, and no payload is sent |
| | `HOPWAKE_TOKEN` | none: sent as a bearer token with marks and the alias and capture lists |

`time_precision` must match the rules file's `time_precision`, or time marks
get journey IDs the taps never see.

The free functions `journey_id`, `time_journey_id`, `format_time`,
`format_alias`, `parse_duration` and `prepare_payload` compute what the hook
sends, for services that want the journey ID themselves.

## Test

```sh
cargo test
```

runs the unit tests and the shared vectors in `../testdata/vectors.json`.

The wire check runs the conformance program against a stand-in for
Hopwake. From the repository root:

```sh
go build -o bin/hookcheck ./cmd/hookcheck
cargo build --release --manifest-path pkg/hook/rust/Cargo.toml
bin/hookcheck -service conformance-rust -- pkg/hook/rust/target/release/conformance
```
