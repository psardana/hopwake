# Follow a Sparkplug B metric from an edge node to a dashboard

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/sparkplug`](../../reference/sparkplug/)

Three Sparkplug B edge nodes, each with three pumps behind it, publish over MQTT the way the Sparkplug 3.0 specification has them: a birth certificate naming every metric with an alias, then data messages that carry only the aliases. A host application keeps the births, names the metrics of each data message and writes them to Kafka as JSON. A store keeps each device's latest data, a readings API serves it, and a dashboard shows it.

In this guide we follow **one real data message** of one pump from the broker to the dashboard, see how Hopwake reads Sparkplug's own namespace and aliases, and then look at two faults that are hard to see from either end alone: a host that stops writing one device, and a device whose data names aliases no birth defined.

**What you'll learn**

- how the tap reads the Sparkplug namespace, learns aliases from births, and names each device `group/edge/device`;
- why births, deaths and commands are left out of the routes, and data is followed;
- how Hopwake says that data could not be named, rather than calling it lost.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the Sparkplug B scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The Sparkplug B pipeline and where Hopwake watches it
  accDescr: Edge nodes publish births and data in the Sparkplug namespace over MQTT; a host application names the metrics from births and writes device data to Kafka. The tap reads the namespace and the Kafka topic.
  E1[Edge node plant/edge-1<br/>pumps 1–3] -->|NBIRTH, DBIRTH, DDATA| M[(Broker<br/>spBv1.0/plant/#)]
  E2[plant/edge-2] --> M
  E3[plant/edge-3] --> M
  M --> H[host application]
  H -->|DDATA as JSON| K[(Kafka<br/>plant.metrics)]
  K --> S[store]
  S --> DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> S & API & DSH
  T{{Hopwake tap}} -. reads .-> M
  T -. reads .-> K
```

## Before you begin

- Docker with Compose, and about 3 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

Start the broker and Kafka first, then Hopwake, then the edge nodes and the host:

```bash
docker compose -f reference/sparkplug/compose.yaml up -d --build mosquitto kafka
HOPWAKE_RULES=../reference/sparkplug/rules.yaml HOPWAKE_FLEET=../reference/sparkplug/fleet.txt \
HOPWAKE_NETWORK=hopwake-sparkplug_default \
  docker compose -f deploy/compose.yaml up -d --build
docker compose -f reference/sparkplug/compose.yaml up -d --build
```

> [!IMPORTANT]
> Sparkplug births are not retained. A tap that starts after an edge node's birth cannot name that node's metrics until its next rebirth, and Hopwake never asks for one: it only reads. Until then, metrics show as `alias:N`. In a running plant, start the tap and wait for a rebirth, or let the host application's next rebirth request do it.

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the Sparkplug pipeline: nine pumps on one data channel and the ones that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sparkplug-fleet-dark.png">
  <img alt="Hopwake's fleet page for the Sparkplug pipeline: nine pumps on one data channel and the ones that need attention" src="img/sparkplug-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch two pumps (a device ID holds slashes, so it is URL-encoded):

```bash
for d in plant%2Fedge-1%2Fpump-1 plant%2Fedge-1%2Fpump-2; do
  curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
    -d '{"minutes":60}' http://localhost:8090/api/devices/$d/watch
done
```

## Follow one data message

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | mqtt:spBv1.0/plant/# (`mqtt:spBv1.0/plant/#`) | tap | receive | 0 ms |
| 2 | kafka:plant.metrics (`kafka:plant.metrics`) | tap | receive | 13 ms |
| 3 | hook:store.stored (`hook:store.stored`) | hook in store | store | 25 ms |
| 4 | hook:api.served (`hook:api.served`) | hook in readings-api | serve | 37 ms |
| 5 | hook:dashboard.served (`hook:dashboard.served`) | hook in dashboard | serve | 37 ms |
<!-- /guide -->

Sparkplug data carries no reading number Hopwake can rely on across the host (its `seq` counts 0 to 255 per edge node), so a reading is known by the device and its own timestamp, to the millisecond:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `sparkplug` |
| device | `plant/edge-1/pump-1` |
| message type | `sparkplug.DDATA` |
| time, rounded down to `1ms` | `2026-11-22T04:52:49.125Z` |
| **journey ID** | **`9df61d49a8f5295288b27fa5f3c77411`** |
<!-- /guide -->

### 1. The Sparkplug namespace

The tap subscribes to the group's namespace. `format: sparkplug` makes it decode Sparkplug's Protobuf payload, keep each edge node's births, and name every metric of a data message from the aliases its births defined. The device is `group/edge/device` from the topic:

<!-- guide:rule hop=mqtt:spBv1.0/plant/# -->
```yaml
  - name: edge nodes, in the Sparkplug namespace
    kind: mqtt
    match: spBv1.0/plant/#
    format: sparkplug
```
<!-- /guide -->

A data message, with its metrics named:

<!-- guide:payload hop=mqtt:spBv1.0/plant/# -->
```json
{
  "metrics": {
    "alias:1": 44.67,
    "alias:2": 2.88,
    "alias:3": true,
    "alias:4": 6
  },
  "seq": 80,
  "timestamp": 1795323169125
}
```
<!-- /guide -->

Births, deaths and commands are messages too, but not readings: the rules file lists them under `ignore_types`, so they never count as a reading that went missing.

### 2. Kafka, written by the host

The host application writes each device's data as JSON:

<!-- guide:rule hop=kafka:plant.metrics -->
```yaml
  - name: device data the host application wrote
    kind: kafka
    match: plant.metrics
    device_field: device
    time_field: time
    as_type: sparkplug.DDATA
```
<!-- /guide -->

<!-- guide:payload hop=kafka:plant.metrics -->
```json
{
  "device": "plant/edge-1/pump-1",
  "flow_lpm": 44.67,
  "pressure_bar": 2.88,
  "running": true,
  "starts": 6,
  "time": "2026-11-22T04:52:49.125Z"
}
```
<!-- /guide -->

### 3. Kept by the store

A store reads the host's topic and keeps each device's latest data in a database, marking each reading stored with Hopwake's Go hook. It works out the journey ID from the device and the time, as the Kafka rule above does:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "plant/edge-1/pump-1",
  "flow_lpm": 44.67,
  "pressure_bar": 2.88,
  "running": true,
  "starts": 6,
  "time": "2026-11-22T04:52:49.125Z"
}
```
<!-- /guide -->

### 4. Served by the readings API

The store's database is what the rest of the platform reads. A small readings API in Go serves a device's latest readings to whoever asks, and marks each reading it serves with Hopwake's Go hook, the first time only. The payload is the reading as served:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "data": {
    "device": "plant/edge-1/pump-1",
    "flow_lpm": 44.67,
    "pressure_bar": 2.88,
    "running": true,
    "starts": 6,
    "time": "2026-11-22T04:52:49.125Z"
  },
  "device": "plant/edge-1/pump-1",
  "time": "2026-11-22T04:52:49.125Z",
  "type": "sparkplug.DDATA"
}
```
<!-- /guide -->

### 5. Shown on a dashboard

A dashboard asks the API for a device's latest readings and shows one tile per reading. Its hook marks what it showed, with the tile as the payload: the reading's fields now sit under `values`. Viewers keep four devices' dashboards open, refreshed every 2 seconds.

Both hops are on demand: a reading nobody asks for is never served, and Hopwake never counts that as a stop. It shows these hops when they happen.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "plant/edge-1/pump-1",
  "time": "2026-11-22T04:52:49.125Z",
  "type": "sparkplug.DDATA",
  "values": {
    "device": "plant/edge-1/pump-1",
    "flow_lpm": 44.67,
    "pressure_bar": 2.88,
    "running": true,
    "starts": 6,
    "time": "2026-11-22T04:52:49.125Z"
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=plant/edge-1/pump-1 -->
> plant/edge-1/pump-1: readings reach every hop, 79ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for plant/edge-1/pump-1: its data reaches Kafka" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sparkplug-device-dark.png">
  <img alt="The device page for plant/edge-1/pump-1: its data reaches Kafka" src="img/sparkplug-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the host changes the fields

<!-- guide:mapping from=mqtt:spBv1.0/plant/# to=kafka:plant.metrics -->
From 45 paired readings of 2 watched devices:

| Field at `kafka:plant.metrics` | Proposed from `mqtt:spBv1.0/plant/#` | Kind |
| --- | --- | --- |
| `flow_lpm` | `metrics.alias:101` | equal |
| `pressure_bar` | `metrics.alias:102` | equal |
| `running` | `metrics.alias:103` | equal |
| `starts` | `metrics.alias:104` | equal |

Not passed on: `metrics.alias:1`, `metrics.alias:2`, `metrics.alias:3`, `metrics.alias:4`, `seq`, `timestamp`.

Added at this hop: `device`, `time`.
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `plant/edge-2/pump-3` | stopped | plant/edge-2/pump-3: readings stop at host. 98 readings since 04:49:25 UTC reached mqtt:spBv1.0/plant/# and never arrived at kafka:plant.metrics. 87 of them could not be read at mqtt:spBv1.0/plant/#: sparkplug: unknown metric alias: DDATA plant/edge-2/pump-3 used alias 201, 202, 203, 204, which no birth of this session defined. |
| `plant/edge-3/pump-1` | stopped | plant/edge-3/pump-1: readings stop at host. 98 readings since 04:49:25 UTC reached mqtt:spBv1.0/plant/# and never arrived at kafka:plant.metrics. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `plant/edge-3/pump-1` | the host stops writing its data to Kafka |
| `plant/edge-2` | the edge node starts a new session: a new NBIRTH with the next `bdSeq`, then its devices' births again |
| `plant/edge-2/pump-3` | is left out of that rebirth, so its data names aliases no birth defined |

<!-- guide:screenshot name=stopped alt="The device page for plant/edge-3/pump-1: its data stops at the host" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sparkplug-stopped-dark.png">
  <img alt="The device page for plant/edge-3/pump-1: its data stops at the host" src="img/sparkplug-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**Data no birth can name.** After `plant/edge-2`'s rebirth, `pump-3`'s data carries aliases its new session never defined. A host cannot name the metrics, and neither can the tap; Hopwake reports it as data that could not be read, with why:

<!-- guide:invalid device=plant/edge-2/pump-3 -->
> At `mqtt:spBv1.0/plant/#`, 94 readings broke the declared schema: sparkplug: unknown metric alias: DDATA plant/edge-2/pump-3 used alias 201, 202, 203, 204, which no birth of this session defined.
<!-- /guide -->

## Make it yours

Point an `mqtt` source at your group's namespace with `format: sparkplug`, list the message types that are not readings under `ignore_types`, and follow the data to wherever your host application writes it (`docs/rules.md`).

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/sparkplug/compose.yaml down -v
```

## Next steps

- [AWS IoT Core](aws.md) and [Azure IoT Hub](azure.md): following a managed cloud from what it delivers.
- [MQTT and Kafka](mqtt-kafka.md): Protobuf over MQTT 5 and hooks in five languages.
