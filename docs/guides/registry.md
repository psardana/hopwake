# Follow a reading through a Confluent Schema Registry

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/registry`](../../reference/registry/)

Ten devices write readings to Kafka in Avro and in Protobuf, each record naming its schema by the registry's ID in its first bytes. A store service reads both topics, keeps what it accepts as JSON on `readings.stored`, and sends what it refuses to a dead-letter topic with the reason in a header. It also keeps each device's latest reading, which a readings API serves and a dashboard shows.

In this guide we follow **one real reading** from Avro to the dashboard, see how Hopwake decodes registry-encoded records without being told the schema, and then watch three things go wrong: a reading lost, a reading refused, and a record whose schema the registry does not have.

**What you'll learn**

- how the tap looks schemas up in the registry by ID, once each, and decodes Avro and Protobuf to JSON;
- how a dead-letter topic becomes a rejection with its reason, not a silent loss;
- how a change in a payload's shape is tied to the schema version that brought it;
- what Hopwake says when it cannot reach the registry.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the Schema Registry scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The Schema Registry pipeline and where Hopwake watches it
  accDescr: Devices write Avro and Protobuf records to Kafka, each naming its schema in the registry; a store keeps what it accepts as JSON and sends what it refuses to a dead-letter topic. The tap reads every topic and looks schemas up in the registry.
  D[Devices<br/>dev-01 … dev-10] -->|Avro| KA[(readings.avro)]
  D -->|Protobuf| KP[(readings.proto)]
  KA --> S[store]
  KP --> S
  S -->|accepted, JSON| KS[(readings.stored)]
  S -->|refused, with a reason| KR[(readings.rejected)]
  S -->|latest reading| DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> API & DSH
  R[(Schema Registry)]
  T{{Hopwake tap}} -. reads .-> KA & KP & KS & KR
  T -. schemas by ID .-> R
```

## Before you begin

- Docker with Compose, and about 3 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

```bash
docker compose -f reference/registry/compose.yaml up -d --build
HOPWAKE_RULES=../reference/registry/rules.yaml HOPWAKE_FLEET=../reference/registry/fleet.txt \
HOPWAKE_NETWORK=hopwake-registry_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the registry pipeline: the Avro and Protobuf channels and the devices that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/registry-fleet-dark.png">
  <img alt="Hopwake's fleet page for the registry pipeline: the Avro and Protobuf channels and the devices that need attention" src="img/registry-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch two devices, so every hop also sends what it holds of their readings:

```bash
for d in dev-01 dev-02; do
  curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
    -d '{"minutes":60}' http://localhost:8090/api/devices/$d/watch
done
```

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | kafka:readings.avro (`kafka:readings.avro`) | tap | receive | 0 ms |
| 2 | kafka:readings.stored (`kafka:readings.stored`) | tap | receive | 20 ms |
| 3 | hook:api.served (`hook:api.served`) | hook in readings-api | serve | 122 ms |
| 4 | hook:dashboard.served (`hook:dashboard.served`) | hook in dashboard | serve | 123 ms |
<!-- /guide -->

These readings carry no sequence number; each is known by its device, its message type and its own time:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `registry` |
| device | `dev-01` |
| message type | `fleet.Reading` |
| time, as the device gave it | `2026-11-22T04:43:32.447Z` |
| **journey ID** | **`782c64176d807459063537809b889105`** |
<!-- /guide -->

### 1. An Avro record, named by the registry

The record's first five bytes are a magic byte and the schema's ID. The tap asks the registry for that schema once, decodes the record to JSON, and keeps the schema for every later record with the same ID:

<!-- guide:rule hop=kafka:readings.avro -->
```yaml
  - name: Avro readings
    kind: kafka
    match: readings.avro
    device_from_key: true
    time_field: time
    format: registry
    registry: {url: "http://schema-registry:8081"}
```
<!-- /guide -->

What the tap decoded:

<!-- guide:payload hop=kafka:readings.avro -->
```json
{
  "device": "dev-01",
  "energy_wh": 238.36,
  "firmware": "2.4.1",
  "power_w": 1796.81,
  "time": "2026-11-22T04:43:32.447Z"
}
```
<!-- /guide -->

### 2. Kept by the store

The store writes what it accepts as JSON, with the message type in a header:

<!-- guide:rule hop=kafka:readings.stored -->
```yaml
  - name: readings the store kept, as JSON
    kind: kafka
    match: readings.stored
    device_from_key: true
    time_field: time
    type_from: MessageType
```
<!-- /guide -->

<!-- guide:payload hop=kafka:readings.stored -->
```json
{
  "device": "dev-01",
  "energy_kwh": 0.23836000000000002,
  "power_kw": 1.79681,
  "time": "2026-11-22T04:43:32.447Z"
}
```
<!-- /guide -->

### 3. Served by the readings API

The store also keeps each device's latest reading in a database. A small readings API in Go serves a device's latest readings to whoever asks, and marks each reading it serves with Hopwake's Go hook, the first time only. The payload is the reading as served:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "data": {
    "device": "dev-01",
    "energy_kwh": 0.23836000000000002,
    "power_kw": 1.79681,
    "time": "2026-11-22T04:43:32.447Z"
  },
  "device": "dev-01",
  "time": "2026-11-22T04:43:32.447Z",
  "type": "fleet.Reading"
}
```
<!-- /guide -->

### 4. Shown on a dashboard

A dashboard asks the API for a device's latest readings and shows one tile per reading. Its hook marks what it showed, with the tile as the payload: the reading's fields now sit under `values`. Viewers keep four devices' dashboards open, refreshed every 2 seconds.

Both hops are on demand: a reading nobody asks for is never served, and Hopwake never counts that as a stop. It shows these hops when they happen.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "dev-01",
  "time": "2026-11-22T04:43:32.447Z",
  "type": "fleet.Reading",
  "values": {
    "device": "dev-01",
    "energy_kwh": 0.23836000000000002,
    "power_kw": 1.79681,
    "time": "2026-11-22T04:43:32.447Z"
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 125ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings arrive on both channels" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/registry-device-dark.png">
  <img alt="The device page for dev-01: its readings arrive on both channels" src="img/registry-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the store changes the fields

<!-- guide:mapping from=kafka:readings.avro to=kafka:readings.stored -->
From 63 paired readings of 2 watched devices:

| Field at `kafka:readings.stored` | Proposed from `kafka:readings.avro` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `energy_kwh` | `energy_wh * 0.001` | scale |
| `power_kw` | `power_w * 0.001` | scale |
| `time` | `time` | equal |

Not passed on: `firmware`.
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-03` | stopped | dev-03: readings stop at store. 25 readings since 04:42:34 UTC reached kafka:readings.avro and never arrived at kafka:readings.stored. |
| `dev-04` | stopped | dev-04: the store rejected 25 readings since 04:42:34 UTC: power out of range. |
| `dev-05` | stopped | dev-05: readings arrive at kafka:readings.proto but cannot be read: schema 9999 not found in the registry. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `dev-03` | the store drops its readings without a word |
| `dev-04` | the store refuses its Protobuf readings, with the reason in a header |
| `dev-05` | its records name a schema ID the registry does not have |
| every device | the schemas gain a version 2 (the shape change shows on each device's page, tied to the version) |

A refusal is not a loss: Hopwake reads the dead-letter topic, so it says *why* `dev-04`'s readings never reached the store.

<!-- guide:screenshot name=stopped alt="The device page for dev-04: its readings are refused by the store, with the reason" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/registry-stopped-dark.png">
  <img alt="The device page for dev-04: its readings are refused by the store, with the reason" src="img/registry-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A record the registry cannot name.** `dev-05`'s records reach the topics, but name a schema ID the registry does not have, so no reader can decode them. Hopwake says where, and why, at every topic it happened:

<!-- guide:invalid device=dev-05 -->
> At `kafka:readings.avro`, 30 readings broke the declared schema: schema 9999 not found in the registry.
>
> At `kafka:readings.proto`, 30 readings broke the declared schema: schema 9999 not found in the registry.
<!-- /guide -->

**When the registry is away.** Stop it and restart the tap, so it has no schemas cached:

```bash
docker compose -f reference/registry/compose.yaml stop schema-registry && docker restart hopwake-tap-1
```

The tap's health then says it could not read the registry, and Hopwake reports the affected hops as *waiting for the tap* rather than blaming the pipeline. Start the registry again with `docker compose -f reference/registry/compose.yaml start schema-registry`.

## Make it yours

Point a source at your registry with `format: registry` and its URL (with credentials if it needs them, `docs/rules.md`). Hopwake needs only read access to the registry; it never registers a schema.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/registry/compose.yaml down -v
```

## Next steps

- [Sparkplug B](sparkplug.md): births, aliases and an edge node that reconnects.
- [Schemas and shapes](../rules.md): declared schemas, resolvers and shape changes.
