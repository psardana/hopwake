# Follow a Sparkplug B metric from an edge node to Kafka

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/sparkplug`](../../reference/sparkplug/)

Three Sparkplug B edge nodes, each with three pumps behind it, publish over MQTT the way the Sparkplug 3.0 specification has them: a birth certificate naming every metric with an alias, then data messages that carry only the aliases. A host application keeps the births, names the metrics of each data message and writes them to Kafka as JSON.

In this guide we follow **one real data message** of one pump from the broker to Kafka, see how Hopwake reads Sparkplug's own namespace and aliases, and then look at two faults that are hard to see from either end alone: a host that stops writing one device, and a device whose data names aliases no birth defined.

**What you'll learn**

- how the tap reads the Sparkplug namespace, learns aliases from births, and names each device `group/edge/device`;
- why births, deaths and commands are left out of the routes, and data is followed;
- how Hopwake says that data could not be named, rather than calling it lost.

<!-- guide:captured -->
*Values captured from a run on 21 November 2026, the Sparkplug B scenario on one machine (`go run ./cmd/guidedoc capture`).*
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
<!-- /guide -->

Sparkplug data carries no reading number Hopwake can rely on across the host (its `seq` counts 0 to 255 per edge node), so a reading is known by the device and its own timestamp, to the millisecond:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `sparkplug` |
| device | `plant/edge-1/pump-1` |
| message type | `sparkplug.DDATA` |
| time, rounded down to `1ms` | `2026-11-21T06:40:04.264Z` |
| **journey ID** | **`89e0ef7cd7e93bead956b481d7cd23df`** |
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
    "flow_lpm": 45.14,
    "pressure_bar": 3.12,
    "running": true,
    "starts": 2
  },
  "seq": 247,
  "timestamp": 1795243204264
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
  "flow_lpm": 45.14,
  "pressure_bar": 3.12,
  "running": true,
  "starts": 2,
  "time": "2026-11-21T06:40:04.264Z"
}
```
<!-- /guide -->

<!-- guide:verdict device=plant/edge-1/pump-1 -->
> plant/edge-1/pump-1: readings reach every hop, 14ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for plant/edge-1/pump-1: its data reaches Kafka" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sparkplug-device-dark.png">
  <img alt="The device page for plant/edge-1/pump-1: its data reaches Kafka" src="img/sparkplug-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the host changes the fields

<!-- guide:mapping from=mqtt:spBv1.0/plant/# to=kafka:plant.metrics -->
From 141 paired readings of 2 watched devices:

| Field at `kafka:plant.metrics` | Proposed from `mqtt:spBv1.0/plant/#` | Kind |
| --- | --- | --- |
| `flow_lpm` | `metrics.flow_lpm` | equal |
| `pressure_bar` | `metrics.pressure_bar` | equal |
| `running` | `metrics.running` | equal |
| `starts` | `metrics.starts` | equal |

Not passed on: `seq`, `timestamp`.

Added at this hop: `device`, `time`.
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `plant/edge-2/pump-3` | stopped | plant/edge-2/pump-3: readings stop at host. 17 readings since 06:39:18 UTC reached mqtt:spBv1.0/plant/# and never arrived at kafka:plant.metrics. They could not be read at mqtt:spBv1.0/plant/#: sparkplug: unknown metric alias: DDATA plant/edge-2/pump-3 used alias 201, 202, 203, 204, which no birth of this session defined. |
| `plant/edge-3/pump-1` | stopped | plant/edge-3/pump-1: readings stop at host. 16 readings since 06:39:20 UTC reached mqtt:spBv1.0/plant/# and never arrived at kafka:plant.metrics. |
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
> At `mqtt:spBv1.0/plant/#`, 24 readings broke the declared schema: sparkplug: unknown metric alias: DDATA plant/edge-2/pump-3 used alias 201, 202, 203, 204, which no birth of this session defined.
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
- [Energy storage](energy-storage.md): Protobuf over MQTT 5 and hooks in five languages.
