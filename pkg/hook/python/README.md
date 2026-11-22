# Hopwake hook for Python

Lets a Python service say that it took in, stored, served, passed on or
dropped a reading, at hops no tap can watch from outside. It follows the contract in
[docs/hooks.md](../../../docs/hooks.md). Python 3.9 or later, standard
library only.

## Use

```python
from hopwake_hook import Hook, STORE, SERVE, RECEIVE, ROUTE, DROP

hook = Hook(tenant="fleet", hop="hook:latest.stored")

hook.mark(STORE, device, seq)                       # readings with a sequence number
hook.mark_boot(STORE, device, boot, seq)            # sources with a boot counter
hook.mark_time(STORE, device, message_type, at)     # readings known by type and time
hook.mark_time_teach(STORE, device, "assetId", "100042", message_type, at)
if not hook.mark_time_alias(SERVE, "assetId", "100042", message_type, at):
    pass  # the alias is not known yet; nothing was sent

ingest.mark(RECEIVE, device, seq)                   # an ingest service took the reading in
ingest.mark(DROP, device, seq, reason="humidity_percent 140 is outside 0 to 100")

hook.close()
```

The ops are `STORE`, `SERVE`, `RECEIVE` (the service took the reading in,
such as an ingest endpoint accepting a device's request), `ROUTE` (it passed
the reading on and where it went acknowledged it) and `DROP` (it refused or
lost the reading). Every mark function takes a keyword-only `reason=`; it is
sent only with a `DROP` mark, and only when not empty.

`Hook` also works as a context manager and closes on exit.

`at` is a `datetime` (a naive one is taken as UTC) or an `int` of Unix
nanoseconds.

Settings, each falling back to the environment when not given:

| Argument | Environment | Default |
| --- | --- | --- |
| `tenant` | `HOPWAKE_TENANT` | required |
| `hop` | | required |
| `endpoint` | `HOPWAKE_OTLP_ENDPOINT` | `http://localhost:4318` |
| `service` | | the hop name |
| `time_precision` (`"1s"`, a `timedelta` or nanoseconds) | `HOPWAKE_TIME_PRECISION` | none |
| `aliases`, the journey service's base URL, for aliases and the capture list | `HOPWAKE_API` | none |

Only a missing tenant or hop raises. Marks return at once and are sent in
the background, in batches, at least once a second, as OTLP/JSON. When
Hopwake cannot be reached they are dropped. `flush()` and `close()` wait at
most 5 seconds by default and return `False` when that was not enough.
`accepted`, `dropped` and `queued` count marks.

The journey ID functions are there for services that need them directly:
`journey_id`, `time_journey_id`, `format_time`, `format_alias` and
`parse_duration`.

### Payload samples

While someone watches a device, a mark can carry what the service holds of
the reading at that hop (see "Payload samples" in `docs/hooks.md`). Every
mark function takes an optional `payload=`: JSON text (`str` or `bytes`), or
a function returning it, which is called only when the device is watched:

```python
hook.mark_time(STORE, device, message_type, at, payload=row_json)
hook.mark_time(STORE, device, message_type, at, payload=lambda: json.dumps(row))
if hook.watching(device):
    ...
```

The hook follows the capture list at `{HOPWAKE_API}/api/capture` every 5
seconds, with `HOPWAKE_TOKEN`. It sends a payload only for a watched device
(for an alias mark, the device the alias names), only when it is a JSON
object, with the project's `redact` fields blanked, and only when that is at
most 16 KB. Without `HOPWAKE_API`, or before the first list arrives, nothing
is watched. A payload function that raises is ignored like a missing payload.

### Aggregated outputs

A job that builds totals marks each output with what went in (see "Aggregated outputs" in `docs/hooks.md`):

```python
hook.mark_window("delta", "100046", day_start, day_end, input_hop="hook:series.stored",
                 inputs=276, devices=["assetId:100046"], output='{"total_kwh": 4.2}')
```

### Kafka headers

`hopwake_hook.kafka.header(msg.headers(), "seq")` reads a header from the
`(key, value)` list confluent-kafka and kafka-python give, the way the tap
does: the first header with that name, as text, `""` when there is none.

## Test

```sh
cd pkg/hook/python
python3 -m unittest discover -s tests -v
```

The tests check every vector in `pkg/hook/testdata/vectors.json`. The wire
check, from the repository root:

```sh
go build -o bin/hookcheck ./cmd/hookcheck
bin/hookcheck -service conformance-python -- python3 pkg/hook/python/conformance.py
```
