# Follow a reading through NATS subjects and a JetStream stream

**Level:** beginner · **Time:** about 15 minutes · **Scenario:** [`reference/nats`](../../reference/nats/)

A gateway publishes ten devices' readings to NATS core subjects like `telemetry.s1.dev-01`. Two ingest workers share those subjects in a queue group, check each reading and publish it with JetStream to `readings.s1.dev-01`. A stream, `READINGS`, keeps the readings of the sites it takes. A store reads the stream through its durable consumer and keeps each device's latest reading. It refuses implausible readings to `rejected.readings.<device>`, with the reason in a header. A readings API serves what was stored, and a dashboard shows it.

In this guide we follow **one real reading** from the first subject to the dashboard, see which NATS subjects the tap may read and which it must leave alone, and then look at two faults: a reading no stream takes, and a reading refused with a reason.

**What you'll learn**

- the difference between a subject (what was published) and a stream (what was kept);
- why the tap reads a stream through a consumer of its own, with rights on that consumer's name only, and never subscribes to the subjects JetStream publishers write to;
- how a worker's hook says what it published, and why it could not.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the NATS scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/nats-pipeline-dark.svg">
  <img alt="A gateway publishes to telemetry subjects; two ingest workers in a queue group publish to readings subjects; the stream READINGS keeps the sites it takes; a store reads it, keeps the latest reading and refuses implausible ones to rejected.readings; a readings API and a dashboard serve it. The tap subscribes to the telemetry and refusal subjects and reads the stream through a consumer of its own; hooks mark the ingest workers, the store, the API and the dashboard." src="img/nats-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`scripts/try.sh nats` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/nats/compose.yaml up -d --build
HOPWAKE_RULES=../reference/nats/rules.yaml HOPWAKE_FLEET=../reference/nats/fleet.txt \
HOPWAKE_NETWORK=hopwake-nats_default TAP_NATS=nats://hopwake-tap:hopwake-tap@nats:4222 \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. NATS's monitoring endpoint is at <http://localhost:8222>. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the NATS pipeline: ten devices and the two that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/nats-fleet-dark.png">
  <img alt="Hopwake's fleet page for the NATS pipeline: ten devices and the two that need attention" src="img/nats-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Telemetry subjects (`nats:telemetry.>`) | tap | receive | 0 ms |
| 2 | Ingest workers (`hook:ingest.published`) | hook in ingest | route | 1 ms |
| 3 | READINGS stream (`jetstream:READINGS`) | tap | receive | 0 ms |
| 4 | Store (`hook:store.stored`) | hook in store | store | 7 ms |
| 5 | Readings API (`hook:api.served`) | hook in readings-api | serve | 208 ms |
| 6 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 208 ms |
<!-- /guide -->

Each device counts its readings, and every worker passes the count on, so a reading is known by the device and that number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `nats` |
| device | `dev-01` |
| sequence number | `124` |
| **journey ID** | **`6926f8dc76b4b50c8fb065945c0d22dd`** |
<!-- /guide -->

### 1. The telemetry subjects

NATS delivers a core message to every subscription on its subject. Subscribers in a queue group share the messages between them, but a subscription outside the group still gets a copy of each. The tap subscribes with no queue group, so it takes nothing from the two ingest workers. The device is a token of the subject:

<!-- guide:rule hop=nats:telemetry.> -->
```yaml
  - name: readings the gateway published
    kind: nats
    match: telemetry.>
    device_from_topic: telemetry.*.{device}
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=nats:telemetry.> -->
```json
{
  "device": "dev-01",
  "humidity_percent": 40,
  "seq": 124,
  "site": "s1",
  "temperature_c": 17.65,
  "time": "2026-11-22T15:34:47.60349986Z"
}
```
<!-- /guide -->

### 2. Published by the ingest workers

An ingest worker publishes each reading it passes on to `readings.<site>.<device>` with JetStream. A JetStream publish is a request: the stream that takes the subject answers that it kept the message. When no stream takes the subject, NATS answers at once that no one is there.

That answer is why the tap does **not** subscribe to `readings.>`. If it did, NATS would count the tap as someone there, and a publish to a subject no stream takes would wait for its five-second timeout instead of failing at once. One worker publishing one reading at a time would fall behind, so the tap would change the pipeline it watches. We found this in a first version of this scenario.

So the workers say what happened themselves, with Hopwake's Go hook: `route` once the stream confirmed a reading, and `drop` with the reason when no stream took it.

<!-- guide:payload hop=hook:ingest.published -->
```json
{
  "device": "dev-01",
  "humidity_percent": 40,
  "seq": 124,
  "site": "s1",
  "temperature_c": 17.65,
  "time": "2026-11-22T15:34:47.60349986Z"
}
```
<!-- /guide -->

### 3. Kept by the stream

The stream `READINGS` keeps what is published on the subjects of the sites `s1` to `s3`. The tap reads what the stream **kept**, through a consumer of its own named `hopwake-tap`. That consumer acks nothing, so it holds no message back and takes none from the store's consumer. After a disconnect, it carries on from the last message it read:

<!-- guide:rule hop=jetstream:READINGS -->
```yaml
  - name: readings the stream kept
    kind: jetstream
    match: READINGS
    device_field: device
    seq_field: seq
```
<!-- /guide -->

The tap's user in this scenario (`reference/nats/nats.conf`) may subscribe to `telemetry.>`, `rejected.readings.>` and its own reply prefix, `_INBOX_hopwake.>`. It may also use the consumer API for the one consumer named `hopwake-tap` on `READINGS`, and nothing else. NATS refuses everything else with a permissions violation, including publishing a reading, pulling from the store's consumer, and deleting or changing that consumer.

### 4. Kept by the store

The store reads `READINGS` through its durable consumer, keeps each device's latest reading in a database, and marks it stored with Hopwake's Go hook:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "dev-01",
  "humidity_percent": 40,
  "seq": 124,
  "site": "s1",
  "temperature_c": 17.65,
  "time": "2026-11-22T15:34:47.60349986Z"
}
```
<!-- /guide -->

### 5. Served and shown

A readings API serves a device's latest readings to whoever asks, and a dashboard shows them; viewers keep four devices' dashboards open. Both hops are on demand, so Hopwake never counts a reading nobody asked for as a stop.

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 10ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/nats-device-dark.png">
  <img alt="The device page for dev-01: its readings reach every hop" src="img/nats-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the ingest workers change the fields

<!-- guide:mapping from=nats:telemetry.> to=hook:ingest.published -->
From 102 paired readings of 2 watched devices:

| Field at `hook:ingest.published` | Proposed from `nats:telemetry.>` | Kind |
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
| `dev-05` | moved to site `s4`; the workers publish its readings to `readings.s4.dev-05`, a subject no stream takes |
| `dev-07` | reports a humidity of 140 %, a broken sensor; the store refuses it to `rejected.readings.dev-07`, with the reason in the `Reason` header |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-05` | stopped | dev-05: the ingest rejected 60 readings since 15:32:39 UTC: no stream takes readings.s4.dev-05. |
| `dev-07` | stopped | dev-07: the store rejected 60 readings since 15:32:39 UTC: humidity_percent 140 is outside 0 to 100. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-05: its readings reach the telemetry subjects and the ingest workers drop them, because no stream takes their subject" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/nats-stopped-dark.png">
  <img alt="The device page for dev-05: its readings reach the telemetry subjects and the ingest workers drop them, because no stream takes their subject" src="img/nats-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**No stream takes it.** JetStream tells the workers at once that no stream takes `readings.s4.dev-05`. There is nothing to retry into, so they carry on, and their hook marks each of dev-05's readings dropped with that reason. Without the hook, Hopwake would still say dev-05's readings stop after the telemetry subjects, but not why.

**A refusal with its reason.** The store publishes the readings it refuses to a subject of their own, with why in a header. The tap reads that subject as a source with the `dead-letter` role:

<!-- guide:rule hop=nats:rejected.readings.> -->
```yaml
  - name: readings the store refused
    kind: nats
    match: rejected.readings.>
    device_field: device
    seq_field: seq
    role: dead-letter
    rejects: hook:store.stored
    reason_header: Reason
```
<!-- /guide -->

## Make it yours

Add a `nats` source for each subject that is published to without waiting for an answer, such as devices' telemetry, and a `jetstream` source for each stream. Leave the subjects that JetStream publishers write to alone, and follow them through their stream. Where a worker publishes to a stream, a hook that marks `route` and `drop` says what it could not publish. Give the tap a user that may subscribe to the `nats` sources' subjects and to `_INBOX_hopwake.>`, and use the consumer API for `hopwake-tap` on each stream ([rules file](../rules.md#nats-sources), [tap](../tap.md)). Set `TAP_NATS` to the server's URL, or `TAP_NATS_CREDS` to a credentials file. A work-queue stream lets only one consumer read a subject, so the tap cannot read it.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/nats/compose.yaml down -v
```

## Next steps

- [RabbitMQ](rabbitmq.md): exchanges read through a queue of the tap's own.
- [Kafka Connect and Flink sinks](sinks.md): sinks followed by their consumer groups.
