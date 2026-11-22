# Follow a reading posted over HTTP or CoAP

**Level:** beginner · **Time:** about 15 minutes · **Scenario:** [`reference/http-coap`](../../reference/http-coap/)

Ten devices post their readings to an ingest service instead of publishing them to a broker: five over HTTP with a bearer token, five over CoAP. The service checks each reading, forwards the ones it accepts to an MQTT broker on `readings/<device>`, and answers the device. A store keeps each device's latest reading. A readings API serves it, and a dashboard shows it.

In this guide we follow **one real reading** from the device's request to the dashboard, see how the ingest service marks each reading with a hook, and then look at two readings it refuses, with its own reasons.

**What you'll learn**

- how a pipeline with no broker at its start is followed from its first hop;
- how a hook says what a service took in and what it refused, without being in the request's way;
- how a refusal, such as a 401 or a CoAP 4.13, becomes a stop with the service's own reason.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the HTTP and CoAP scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/http-coap-pipeline-dark.svg">
  <img alt="Devices post over HTTP with a bearer token or over CoAP to an ingest service, which marks each reading with a hook and forwards what it accepts to an MQTT broker; a store keeps the latest reading; a readings API and a dashboard serve it. The tap reads the broker; hooks mark the ingest service, the store, the API and the dashboard." src="img/http-coap-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`scripts/try.sh http-coap` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/http-coap/compose.yaml up -d --build
HOPWAKE_RULES=../reference/http-coap/rules.yaml HOPWAKE_FLEET=../reference/http-coap/fleet.txt \
HOPWAKE_NETWORK=hopwake-http-coap_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the HTTP and CoAP pipeline: ten devices and the two that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/http-coap-fleet-dark.png">
  <img alt="Hopwake's fleet page for the HTTP and CoAP pipeline: ten devices and the two that need attention" src="img/http-coap-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Ingest service (`hook:ingest.accepted`) | hook in ingest | receive | 0 ms |
| 2 | Readings topic (`mqtt:readings/+`) | tap | receive | 0 ms |
| 3 | Store (`hook:store.stored`) | hook in store | store | 16 ms |
| 4 | Readings API (`hook:api.served`) | hook in readings-api | serve | 1586 ms |
| 5 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 1586 ms |
<!-- /guide -->

Each device counts its readings, and the service passes the count on, so a reading is known by the device and that number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `http-coap` |
| device | `dev-01` |
| sequence number | `132` |
| **journey ID** | **`5a8d9a84d5f71c356592ed4b8376660a`** |
<!-- /guide -->

### 1. Taken in by the ingest service

There is no broker between a device and the ingest service, so there is nothing for the tap to read: the service says what happened itself, with Hopwake's Go hook. It marks `receive` once it has forwarded a reading, and `drop` with the reason when it refuses one. A mark returns at once and is sent in the background, so the device's request never waits for Hopwake ([hooks](../hooks.md)).

```go
hk, _ := hook.New(ctx, hook.Config{Hop: "hook:ingest.accepted", Service: "ingest"})

// accepted and forwarded
hk.Mark(ctx, hook.Receive, r.Device, r.Seq, hook.WithPayload(body))

// refused, with why
hk.Mark(ctx, hook.Drop, r.Device, r.Seq, hook.WithReason("401: the device's token has expired"))
```

<!-- guide:payload hop=hook:ingest.accepted -->
```json
{
  "device": "dev-01",
  "humidity_percent": 42,
  "seq": 132,
  "temperature_c": 17.19,
  "time": "2026-11-22T15:29:01.262257982Z"
}
```
<!-- /guide -->

### 2. The readings topic

The service forwards each reading it accepts to `readings/<device>`, and the tap reads it there:

<!-- guide:rule hop=mqtt:readings/+ -->
```yaml
  - name: readings the ingest service forwarded
    kind: mqtt
    match: readings/+
    device_field: device
    seq_field: seq
```
<!-- /guide -->

### 3. Kept by the store

The store reads `readings/+`, keeps each device's latest reading in a database, and marks it stored:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "dev-01",
  "humidity_percent": 42,
  "seq": 132,
  "temperature_c": 17.19,
  "time": "2026-11-22T15:29:01.262257982Z"
}
```
<!-- /guide -->

### 4. Served and shown

A readings API serves a device's latest readings to whoever asks, and a dashboard shows them; viewers keep four devices' dashboards open. Both hops are on demand, so Hopwake never counts a reading nobody asked for as a stop.

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 12ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/http-coap-device-dark.png">
  <img alt="The device page for dev-01: its readings reach every hop" src="img/http-coap-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the ingest service changes the fields

<!-- guide:mapping from=hook:ingest.accepted to=mqtt:readings/+ -->
From 112 paired readings of 2 watched devices:

| Field at `mqtt:readings/+` | Proposed from `hook:ingest.accepted` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `humidity_percent` | `humidity_percent` | equal |
| `seq` | `seq` | equal |
| `temperature_c` | `temperature_c` | equal |
| `time` | `time` | equal |
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `dev-03` | posts over HTTP with last year's token; the service answers 401 |
| `dev-08` | adds a diagnostics block to each reading; its CoAP payloads grow over the service's 512-byte limit, and it answers 4.13 |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-03` | stopped | dev-03: the ingest rejected 69 readings since 15:26:37 UTC: 401: the device's token has expired. |
| `dev-08` | stopped | dev-08: the ingest rejected 69 readings since 15:26:37 UTC: 4.13: a payload of 760 bytes is over the 512-byte limit. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-03: the ingest service refuses its readings because its token has expired" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/http-coap-stopped-dark.png">
  <img alt="The device page for dev-03: the ingest service refuses its readings because its token has expired" src="img/http-coap-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**Refused, with the service's reason.** A device that gets a 401 or a 4.13 may retry, log it on the device, or give up; none of that reaches the people who run the pipeline. The ingest service knows the device, the reading and why it refused it, and its hook says so. Hopwake counts those readings as stopped at the ingest service and gives its reason.

A request the service cannot read at all, such as one a load balancer turns away first, is not marked. Its device then shows as quiet rather than refused.

## Make it yours

Make a hook source for your ingest service in the rules file and put it first in the route ([rules file](../rules.md)). In the service, mark each reading where you already decide its fate: `receive` once it is forwarded, `drop` with the reason when you refuse it ([hooks](../hooks.md); every hook language has both). Then follow the readings onward with the tap, from where the service forwards them.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/http-coap/compose.yaml down -v
```

## Next steps

- [Edge store-and-forward](edge.md): gateways that say what they did with each reading.
- [MQTT and Kafka](mqtt-kafka.md): hooks in five languages.
