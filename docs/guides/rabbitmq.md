# Follow a reading through RabbitMQ exchanges

**Level:** beginner · **Time:** about 15 minutes · **Scenario:** [`reference/rabbitmq`](../../reference/rabbitmq/)

A gateway publishes ten devices' readings to a RabbitMQ topic exchange, `telemetry`, with routing keys like `plant.s1.dev-01`. An ingest worker reads its own queue there, checks each reading and publishes it to a second exchange, `readings`. A store reads its queue there and keeps each device's latest reading. It refuses implausible readings to a third exchange, `readings.rejected`, with the reason in a header. A readings API serves what was stored, and a dashboard shows it.

In this guide we follow **one real reading** from the first exchange to the dashboard, see how the tap reads exchanges without touching the pipeline's queues, and then look at two faults: a worker that drops a device, and a reading refused with a reason.

**What you'll learn**

- why the tap needs a queue of its own in RabbitMQ, and the few rights that takes;
- how a `binding` picks the messages the tap reads from an exchange;
- how a refusal exchange with a reason header becomes a stop with its reason.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the RabbitMQ scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/rabbitmq-pipeline-dark.svg">
  <img alt="A gateway publishes to the telemetry exchange; an ingest worker reads its queue and publishes to the readings exchange; a store reads its queue, keeps the latest reading and refuses implausible ones to readings.rejected; a readings API and a dashboard serve it. The tap reads the three exchanges through queues of its own; hooks mark the store, the API and the dashboard." src="img/rabbitmq-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`scripts/try.sh rabbitmq` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/rabbitmq/compose.yaml up -d --build
HOPWAKE_RULES=../reference/rabbitmq/rules.yaml HOPWAKE_FLEET=../reference/rabbitmq/fleet.txt \
HOPWAKE_NETWORK=hopwake-rabbitmq_default TAP_RABBITMQ=amqp://hopwake-tap:hopwake-tap@rabbitmq:5672/ \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. RabbitMQ's own console is at <http://localhost:15672> (user `app`, password `app`). The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the RabbitMQ pipeline: ten devices and the two that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/rabbitmq-fleet-dark.png">
  <img alt="Hopwake's fleet page for the RabbitMQ pipeline: ten devices and the two that need attention" src="img/rabbitmq-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Telemetry exchange (`rabbitmq:telemetry`) | tap | receive | 0 ms |
| 2 | Readings exchange (`rabbitmq:readings`) | tap | receive | 2 ms |
| 3 | Store (`hook:store.stored`) | hook in store | store | 7 ms |
| 4 | Readings API (`hook:api.served`) | hook in readings-api | serve | 393 ms |
| 5 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 393 ms |
<!-- /guide -->

Each device counts its readings, and every worker passes the count on, so a reading is known by the device and that number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `rabbitmq` |
| device | `dev-01` |
| sequence number | `124` |
| **journey ID** | **`2c0c629b34483f148649eda37ff24849`** |
<!-- /guide -->

### 1. The telemetry exchange

RabbitMQ hands a message only to the queues bound to its exchange, so a reader that only listens is not possible: the tap needs a queue of its own. For each exchange it watches, it declares one, exclusive to its connection and deleted when it goes, named `hopwake.tap.<host>.<pid>.<n>`, and binds it with the source's `binding`. The pipeline's own queues are never touched: the workers get every message as before, and the tap gets a copy.

<!-- guide:rule hop=rabbitmq:telemetry -->
```yaml
  - name: readings the gateway published
    kind: rabbitmq
    match: telemetry
    binding: plant.#
    device_field: device
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=rabbitmq:telemetry -->
```json
{
  "device": "dev-01",
  "humidity_percent": 40,
  "seq": 124,
  "site": "s1",
  "temperature_c": 17.65,
  "time": "2026-11-22T13:59:36.547847713Z"
}
```
<!-- /guide -->

The tap's user in this scenario has exactly the rights that takes: configure, write and read on queues named `hopwake.*`, and read on the three exchanges. With those it cannot publish to an exchange, read the store's queue, or declare a queue of another name; RabbitMQ refuses each with `ACCESS_REFUSED`. Its queue holds at most 100,000 messages (`TAP_RABBITMQ_QUEUE`); past that the broker drops the oldest of them, which affects only the tap, never the pipeline's publishers.

### 2. The readings exchange

The ingest worker publishes each reading it passes on to `readings`, routing key the device. The tap binds to every routing key there (`#`, the default):

<!-- guide:rule hop=rabbitmq:readings -->
```yaml
  - name: readings the ingest worker passed on
    kind: rabbitmq
    match: readings
    device_field: device
    seq_field: seq
```
<!-- /guide -->

### 3. Kept by the store

The store reads its queue on `readings`, keeps each device's latest reading in a database, and marks it stored with Hopwake's Go hook:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "dev-01",
  "humidity_percent": 40,
  "seq": 124,
  "site": "s1",
  "temperature_c": 17.65,
  "time": "2026-11-22T13:59:36.547847713Z"
}
```
<!-- /guide -->

### 4. Served and shown

A readings API serves a device's latest readings to whoever asks, and a dashboard shows them; viewers keep four devices' dashboards open. Both hops are on demand, so Hopwake never counts a reading nobody asked for as a stop.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "dev-01",
  "time": "2026-11-22T13:59:36.547847713Z",
  "values": {
    "device": "dev-01",
    "humidity_percent": 40,
    "seq": 124,
    "site": "s1",
    "temperature_c": 17.65,
    "time": "2026-11-22T13:59:36.547847713Z"
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 6ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/rabbitmq-device-dark.png">
  <img alt="The device page for dev-01: its readings reach every hop" src="img/rabbitmq-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the ingest worker changes the fields

It changes none: Hopwake proposes every field as equal, which is itself worth knowing before a worker grows.

<!-- guide:mapping from=rabbitmq:telemetry to=rabbitmq:readings -->
From 103 paired readings of 2 watched devices:

| Field at `rabbitmq:readings` | Proposed from `rabbitmq:telemetry` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `humidity_percent` | `humidity_percent` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temperature_c` | `temperature_c` | equal |
| `time` | `time` | equal |
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `dev-03` | the ingest worker drops its readings |
| `dev-04` | reports 200 °C, a broken sensor; the store refuses it to `readings.rejected`, with the reason in the `x-reason` header |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-03` | stopped | dev-03: readings stop at ingest. 58 readings since 13:57:30 UTC reached rabbitmq:telemetry and never arrived at rabbitmq:readings. |
| `dev-04` | stopped | dev-04: the store rejected 59 readings since 13:57:28 UTC: temperature_c 200 is outside -40 to 85. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-03: its readings reach the telemetry exchange and stop at the ingest worker" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/rabbitmq-stopped-dark.png">
  <img alt="The device page for dev-03: its readings reach the telemetry exchange and stop at the ingest worker" src="img/rabbitmq-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A refusal with its reason.** The store publishes the readings it refuses to their own exchange, with why in a header. The tap reads that exchange as a source with the `dead-letter` role, which says which hop the readings never reach and where the reason is:

<!-- guide:rule hop=rabbitmq:readings.rejected -->
```yaml
  - name: readings the store refused
    kind: rabbitmq
    match: readings.rejected
    device_field: device
    seq_field: seq
    role: dead-letter
    rejects: hook:store.stored
    reason_header: x-reason
```
<!-- /guide -->

A pipeline that dead-letters with RabbitMQ's own mechanism, a queue with `x-dead-letter-exchange`, works the same way: point a source at the dead-letter exchange.

## Make it yours

Add a `rabbitmq` source per exchange you want followed, with the `binding` that picks its messages, and give the tap a user with configure, write and read on `^hopwake\.` and read on those exchanges ([rules file](../rules.md#rabbitmq-sources), [tap](../tap.md)). Set `TAP_RABBITMQ` to its AMQP URL (`amqps://` for TLS).

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/rabbitmq/compose.yaml down -v
```

## Next steps

- [MQTT and Kafka](mqtt-kafka.md): Protobuf over MQTT 5 and hooks in five languages.
- [Kafka Connect and Flink sinks](sinks.md): sinks followed by their consumer groups.
