# Follow a reading through an edge gateway that stores and forwards

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/edge`](../../reference/edge/)

Three edge gateways each read four sensors on their site and forward every reading to a central MQTT broker. A gateway that cannot send keeps readings in a buffer of 100 and sends them when it can again, oldest first, each with its own time and sequence number; a full buffer drops its oldest reading. A store keeps each sensor's latest reading, a readings API serves it, and a dashboard shows it.

Readings that wait at the edge and arrive minutes later are normal for such a pipeline. In this guide we follow **one real reading** of one sensor from its gateway to the dashboard, and then take two gateways off the air in different ways, to see how Hopwake tells readings that are **held** at a gateway, readings that arrived **late**, and readings that were **lost** apart.

**What you'll learn**

- how a gateway says what it did with each reading, in device marks: sent at once, kept, or dropped and why;
- how `holds` on a route step lets readings wait at a hop without being called lost;
- what Hopwake says while a gateway keeps readings, and after it sends them.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the edge store-and-forward scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: Edge gateways that store and forward, and where Hopwake watches them
  accDescr: Sensors on three sites report to their edge gateway; each gateway forwards readings to a central MQTT broker, keeping them in a buffer while it cannot, and publishes device marks saying what it did with each reading. A store keeps the latest readings, a readings API serves them, a dashboard shows them. The tap reads the readings and the marks; hooks mark the store, the API and the dashboard.
  S1[Sensors 01–04] --> G1[gw-1]
  S2[Sensors 05–08] --> G2[gw-2]
  S3[Sensors 09–12] --> G3[gw-3]
  G1 & G2 & G3 -->|readings| M[(Central broker<br/>sites/+/up)]
  G1 & G2 & G3 -.->|marks| MK[(sites/+/marks/+)]
  M --> ST[store]
  ST --> DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> ST & API & DSH
  T{{Hopwake tap}} -. reads .-> M
  T -. reads .-> MK
```

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/edge/compose.yaml up -d --build
HOPWAKE_RULES=../reference/edge/rules.yaml HOPWAKE_FLEET=../reference/edge/fleet.txt \
HOPWAKE_NETWORK=hopwake-edge_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the edge pipeline: twelve sensors, four of them held at their gateway" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/edge-fleet-dark.png">
  <img alt="Hopwake's fleet page for the edge pipeline: twelve sensors, four of them held at their gateway" src="img/edge-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch two sensors:

```bash
for d in sensor-01 sensor-02; do
  curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
    -d '{"minutes":60}' http://localhost:8090/api/devices/$d/watch
done
```

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Edge gateway (`device:edge.gateway`) | the device's own mark | send | 0 ms |
| 2 | Central broker (`mqtt:sites/+/up`) | tap | receive | 4 ms |
| 3 | Store (`hook:store.stored`) | hook in store | store | 14 ms |
| 4 | Readings API (`hook:api.served`) | hook in readings-api | serve | 1665 ms |
| 5 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 1666 ms |
<!-- /guide -->

Each sensor counts its readings, and the gateway passes the count on, so a reading is known by the sensor and that number, at the gateway and everywhere after it:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `edge` |
| device | `sensor-01` |
| sequence number | `82` |
| **journey ID** | **`9e3e42271a3087f8f4b22804b2bbaff2`** |
<!-- /guide -->

### 1. The edge gateway

A gateway is out at the site, often on a cellular link, and Hopwake cannot read its local traffic. The gateway says what it did with each reading instead, in a small JSON message on a topic of its own per sensor: `send` when it forwarded the reading at once, `store` when it kept it, `drop` when it had to throw it away, with why. Each mark carries the reading's sequence number and when the gateway did it. Marks it cannot send while its uplink is down are kept too and go out first when it is back. The tap turns each mark into a hop event, deriving the journey ID exactly as for the reading:

<!-- guide:rule hop=device:edge.gateway -->
```yaml
  - name: what the gateways say they did with each reading
    kind: device
    match: edge.gateway
    topic: sites/+/marks/+
    device_from_topic: sites/+/marks/{device}
```
<!-- /guide -->

The route says readings may wait at the gateway for up to 30 minutes:

```yaml
route:
  - hop: device:edge.gateway
    label: Edge gateway
    holds: 30m
  - hop: mqtt:sites/+/up
    label: Central broker
    via: edge gateway
```

### 2. The central broker

The gateway forwards each reading, with its own time and sequence number:

<!-- guide:rule hop=mqtt:sites/+/up -->
```yaml
  - name: readings the gateways forwarded
    kind: mqtt
    match: sites/+/up
    device_field: sensor
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:sites/+/up -->
```json
{
  "gateway": "gw-1",
  "humidity_percent": 39,
  "sensor": "sensor-01",
  "seq": 82,
  "temperature_c": 18.55,
  "time": "2026-11-22T09:51:07.307680926Z"
}
```
<!-- /guide -->

### 3. Kept by the store

The store reads the central broker, keeps each sensor's latest reading in a database, and marks it stored with Hopwake's Go hook:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "gateway": "gw-1",
  "humidity_percent": 39,
  "sensor": "sensor-01",
  "seq": 82,
  "temperature_c": 18.55,
  "time": "2026-11-22T09:51:07.307680926Z"
}
```
<!-- /guide -->

### 4. Served and shown

A readings API serves a sensor's latest readings to whoever asks, and a dashboard shows them; viewers keep four sensors' dashboards open. Both hops are on demand, so Hopwake never counts a reading nobody asked for as a stop.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "sensor-01",
  "time": "2026-11-22T09:51:07.307680926Z",
  "values": {
    "gateway": "gw-1",
    "humidity_percent": 39,
    "sensor": "sensor-01",
    "seq": 82,
    "temperature_c": 18.55,
    "time": "2026-11-22T09:51:07.307680926Z"
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=sensor-01 -->
> sensor-01: readings reach every hop, 1.7s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for sensor-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/edge-device-dark.png">
  <img alt="The device page for sensor-01: its readings reach every hop" src="img/edge-device-light.png" width="900">
</picture>
<!-- /guide -->

## Take two gateways off the air

| Gateway | What was planted |
| --- | --- |
| `gw-2` (sensor-05 to 08) | its uplink is down for three minutes: nothing arrives centrally, marks included; then it sends what it kept |
| `gw-3` (sensor-09 to 12) | the broker starts refusing its readings, as after a changed permission; it keeps them, and its marks still arrive |

Both gateways keep 100 readings at most, the four sensors' together, and drop the oldest past that.

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `sensor-09` | held | sensor-09: readings are held at the edge gateway. 23 readings since 09:49:07 UTC have not reached mqtt:sites/+/up yet; they may wait there up to 30m0s. 34 readings kept at device:edge.gateway since 09:46:17 UTC never went on: buffer full (100 readings): oldest dropped. |
| `sensor-10` | held | sensor-10: readings are held at the edge gateway. 23 readings since 09:49:07 UTC have not reached mqtt:sites/+/up yet; they may wait there up to 30m0s. 34 readings kept at device:edge.gateway since 09:46:17 UTC never went on: buffer full (100 readings): oldest dropped. |
| `sensor-11` | held | sensor-11: readings are held at the edge gateway. 23 readings since 09:49:07 UTC have not reached mqtt:sites/+/up yet; they may wait there up to 30m0s. 34 readings kept at device:edge.gateway since 09:46:17 UTC never went on: buffer full (100 readings): oldest dropped. |
| `sensor-12` | held | sensor-12: readings are held at the edge gateway. 23 readings since 09:49:07 UTC have not reached mqtt:sites/+/up yet; they may wait there up to 30m0s. 34 readings kept at device:edge.gateway since 09:46:17 UTC never went on: buffer full (100 readings): oldest dropped. |
<!-- /guide -->

**While a gateway keeps readings, they are held, not lost.** gw-3's marks say it keeps every reading, and none reaches the central broker. Within the 30 minutes the route allows, Hopwake calls that **held** at the edge gateway, and it does not alert. Past them, the same readings would be a stop at the edge gateway.

<!-- guide:screenshot name=stopped alt="The device page for sensor-09: its readings are held at the edge gateway" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/edge-stopped-dark.png">
  <img alt="The device page for sensor-09: its readings are held at the edge gateway" src="img/edge-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**While the uplink is down, the sensors are silent.** For the three minutes gw-2 was off the air, nothing came from it, marks included, so its sensors were silent, the same as sensors that stopped sending. Hopwake cannot see into a site it has no link to.

**Once it is back, late is told apart from lost.** gw-2 sends its marks first, with the times it kept each reading, then the readings, oldest first. A reading that waited at the gateway for longer than the grace is **late**; Hopwake counts them and says how long the longest waited. The buffer could not keep all three minutes, so the gateway dropped the oldest, and its marks say so: those readings are **lost**, with the gateway's reason. The sensor itself is fine again, so its verdict is ok, and the sentence says the rest.

## Make it yours

Have the gateway publish a device mark per reading ([rules file](../rules.md#device-marks)): `send`, `store` or `drop` with a `reason`, with the reading's sequence number or time, and `at`, when it did it. Put its device source first in the route, with `holds` as long as the gateway may keep readings. A gateway that runs the C hook (`pkg/hook/c`) keeps its marks while its link is down and sends them when it is back.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/edge/compose.yaml down -v
```

## Next steps

- [LoRaWAN](lorawan.md): readings through gateways and a network server.
- [MQTT and Kafka](mqtt-kafka.md): Protobuf over MQTT 5 and hooks in five languages.
