# Follow a reading from MQTT through Kafka to the services that serve it

**Level:** intermediate · **Time:** about 30 minutes · **Scenario:** [`reference/mqtt-kafka`](../../reference/mqtt-kafka/)

Fifty devices report over MQTT 5 in Protobuf: energy counters, power and battery values every few seconds. A bridge moves the readings to Kafka, a Java service keeps the latest readings, a Python service writes a time series, and a Rust API, a .NET dashboard API and a Node reports API serve them. Halfway along, the reading stops being known by the device's serial and becomes known by an asset ID from the asset registry.

In this guide we follow **one real measurement** through all ten hops and look at what Hopwake sees at each one: the payload, the rule that reads it, and how the hop is tied to the same reading. Then we break the pipeline in seven ways and read what Hopwake says about each.

**What you'll learn**

- how a tap reads MQTT and Kafka from the side, and how a hook marks a hop inside a service;
- how every hop works out the same journey ID on its own, even after the device's name changes;
- how Hopwake says where readings stop and why, and tells a team by webhook;
- how payload samples let it propose how each service changes the fields.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the MQTT and Kafka scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The MQTT and Kafka pipeline and where Hopwake watches it
  accDescr: Devices publish over MQTT 5; a bridge moves readings to Kafka; services in Java, Python, Rust, .NET and Node store and serve them. Taps read MQTT and Kafka; hooks mark the hops inside services.
  C[Device<br/>SN00000030] -->|MQTT 5, Protobuf| B[(Broker<br/>fleet/+/telemetry)]
  B --> BR[mqtt-kafka-bridge]
  BR --> K1[(Kafka<br/>device.measurements)]
  K1 --> MS[measurements-service<br/>Java]
  MS --> K2[(Kafka<br/>series.points)]
  K2 --> TI[series-ingest<br/>Python]
  TI --> API[measurements-api<br/>Rust]
  API --> AP[dashboard-api<br/>.NET]
  API --> PB[reports-api<br/>Node]
  T{{Hopwake tap}} -. reads .-> B
  T -. reads .-> K1
  T -. reads .-> K2
```

Hopwake never sits in the path. Its **tap** reads copies of MQTT and Kafka traffic with read-only rights; its **hooks**, small libraries inside each service, mark the hops a tap cannot see: a row stored, a response served. If Hopwake is down, the pipeline does not notice.

## Before you begin

- Docker with Compose, and about 6 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

Start the pipeline, with two faults that are off by default switched on after 150 seconds:

```bash
BRIDGE_FAULT_DROP_DEVICES=SN00000042 SERIES_FAULT_SKIP_ASSETS=100046 FAULT_AFTER=150s \
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/mqtt-kafka/compose.yaml up -d --build
```

Start Hopwake beside it:

```bash
HOPWAKE_RULES=../reference/mqtt-kafka/rules.yaml HOPWAKE_PROTOS=../reference/mqtt-kafka/protos \
HOPWAKE_PROFILES=../reference/mqtt-kafka/profiles HOPWAKE_FLEET=../reference/mqtt-kafka/fleet.txt \
HOPWAKE_NETWORK=hopwake-mqtt-kafka_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner` (a test user of the local sign-in provider). After a minute the fleet page lists 50 devices and meters.

<!-- guide:screenshot name=fleet alt="The fleet page: each channel drawn as its route of hops, with the devices that need attention and where their readings stop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/mqtt-kafka-fleet-dark.png">
  <img alt="The fleet page: each channel drawn as its route of hops, with the devices that need attention and where their readings stop" src="img/mqtt-kafka-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch one device, so that every hop also sends what it holds of each reading:

```bash
curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
  -d '{"minutes":60}' http://localhost:8090/api/devices/SN00000030/watch
```

## Follow one reading

This is the reading we follow, and the ten hops it crossed:

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Device (`device:device.sent`) | the device's own mark | send | 0 ms |
| 2 | MQTT (`mqtt:fleet/+/telemetry`) | tap | receive | 0 ms |
| 3 | Measurements topic (`kafka:device.measurements`) | tap | receive | 6 ms |
| 4 | Measurements service (`hook:measurements-service.received`) | hook in measurements-service | receive | 10 ms |
| 5 | Latest readings (`hook:latest.stored`) | hook in measurements-service | store | 9 ms |
| 6 | Series points (`kafka:series.points`) | tap | receive | 17 ms |
| 7 | Time-series store (`hook:series.stored`) | hook in series-ingest | store | 171 ms |
| 8 | Measurements API (`hook:api.served`) | hook in measurements-api | serve | 2654 ms |
| 9 | App (`hook:dashboardapi.served`) | hook in dashboard-api | serve | 2655 ms |
| 10 | Reports API (`hook:reports.served`) | hook in reports-api | serve | 2673 ms |
<!-- /guide -->

Every hop worked out the same **journey ID** on its own. Readings here carry no sequence number, so the ID is a SHA-256 over the project, the device, the message type and the device's own time, rounded down to the second (because the time-series store keeps only seconds):

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `mqtt-kafka` |
| device | `SN00000030` |
| message type | `telemetry.measurements.Measurement` |
| time, rounded down to `1s` | `2026-11-22T04:20:10Z` |
| **journey ID** | **`427da431ec4e64b535d246c141ce237d`** |
<!-- /guide -->

Any hop that can see those four values gets the same ID, without talking to any other hop. That is what lets Hopwake join hops it watches from the outside with hops marked from the inside.

### 1. The device marks its own send

Newer firmware marks each send with Hopwake's C hook, on the device's own topic `fleet/{serial}/marks`. It carries no payload: it only says "I sent the reading measured at this time". This is how Hopwake can later tell a reading lost between the device and the broker from a device that is switched off.

<!-- guide:rule hop=device:device.sent -->
```yaml
  - name: what the devices say they sent
    kind: device
    match: device.sent
    topic: fleet/+/marks
    device_from_topic: fleet/{device}/marks
```
<!-- /guide -->

### 2. The broker: MQTT 5, Protobuf

The device publishes to `fleet/SN00000030/telemetry`, with the message type as an MQTT 5 user property. The tap subscribes read-only, takes the device from the topic, decodes the Protobuf by the type the property names, and finds the time in `measured_at`:

<!-- guide:rule hop=mqtt:fleet/+/telemetry -->
```yaml
  - name: devices
    kind: mqtt
    match: fleet/+/telemetry
    device_from_topic: fleet/{device}/telemetry
    format: protobuf
    proto: {path: protos, type_from: MessageType}
    time_field: measured_at, timestamp
```
<!-- /guide -->

What the tap read, decoded:

<!-- guide:payload hop=mqtt:fleet/+/telemetry -->
```json
{
  "battery": {
    "case_temp_c": 21.13,
    "current_a": 5.72,
    "soc_percent": 38.67,
    "temp_c": 29.68,
    "voltage_v": 51.88
  },
  "counters": {
    "battery_charge_wh": 84.75,
    "battery_discharge_wh": 57.15,
    "grid_export_wh": 74.28,
    "grid_import_wh": 37.35,
    "house_wh": 117.36,
    "pv_wh": 190.25
  },
  "measured_at": "2026-11-22T04:20:10.118Z",
  "mode": 2,
  "power": {
    "battery_w": 1297.17,
    "grid_w": -2460.24,
    "house_w": 2671.16,
    "pv_w": 4920.17
  }
}
```
<!-- /guide -->

### 3. Kafka, after the bridge

The bridge routes measurements to `device.measurements` and puts the serial in a Kafka header. The tap, in its own consumer group, reads the header:

<!-- guide:rule hop=kafka:device.measurements -->
```yaml
  - name: measurements from the bridge
    kind: kafka
    match: device.measurements
    device_header: DeviceSerial
    format: protobuf
    proto: {path: protos, type_from: MessageType}
    time_field: measured_at
```
<!-- /guide -->

The payload is the same reading, unchanged:

<!-- guide:payload hop=kafka:device.measurements -->
```json
{
  "battery": {
    "case_temp_c": 21.13,
    "current_a": 5.72,
    "soc_percent": 38.67,
    "temp_c": 29.68,
    "voltage_v": 51.88
  },
  "counters": {
    "battery_charge_wh": 84.75,
    "battery_discharge_wh": 57.15,
    "grid_export_wh": 74.28,
    "grid_import_wh": 37.35,
    "house_wh": 117.36,
    "pv_wh": 190.25
  },
  "measured_at": "2026-11-22T04:20:10.118Z",
  "mode": 2,
  "power": {
    "battery_w": 1297.17,
    "grid_w": -2460.24,
    "house_w": 2671.16,
    "pv_w": 4920.17
  }
}
```
<!-- /guide -->

### 4. The measurements service takes it in

The Java service consumes the topic. Hopwake's Spring Boot starter marks each record it handled, with no change to the listener; the service tells the starter which reading a record carries, and hands over the decoded measurement as the payload:

<!-- guide:rule hop=hook:measurements-service.received -->
```yaml
  - {name: measurements the measurements service took in, kind: hook, match: measurements-service.received}
```
<!-- /guide -->

<!-- guide:payload hop=hook:measurements-service.received -->
```json
{
  "measured_at": "2026-11-22T04:20:10.118Z",
  "mode": 2,
  "counters": {
    "house_wh": 117.36,
    "pv_wh": 190.25,
    "grid_import_wh": 37.35,
    "grid_export_wh": 74.28,
    "battery_charge_wh": 84.75,
    "battery_discharge_wh": 57.15
  },
  "power": {
    "pv_w": 4920.17,
    "battery_w": 1297.17,
    "grid_w": -2460.24,
    "house_w": 2671.16
  },
  "battery": {
    "soc_percent": 38.67,
    "current_a": 5.72,
    "voltage_v": 51.88,
    "temp_c": 29.68,
    "case_temp_c": 21.13
  }
}
```
<!-- /guide -->

### 5. Latest readings: where the name changes

The service stores the reading as the device's latest readings, keyed by serial. It also looks up the asset ID in its the asset registry, because everything after this hop is keyed by asset ID. Its hook **teaches** Hopwake that pair: the mark names both the serial and `assetId:100030`. The payload is the row it stored:

<!-- guide:payload hop=hook:latest.stored -->
```json
{
  "serial": "SN00000030",
  "message_type": "telemetry.measurements.Measurement",
  "measurement_time": "2026-11-22T04:20:10.118Z",
  "data": {
    "measured_at": "2026-11-22T04:20:10.118Z",
    "mode": 2,
    "counters": {
      "house_wh": 117.36,
      "pv_wh": 190.25,
      "grid_import_wh": 37.35,
      "grid_export_wh": 74.28,
      "battery_charge_wh": 84.75,
      "battery_discharge_wh": 57.15
    },
    "power": {
      "pv_w": 4920.17,
      "battery_w": 1297.17,
      "grid_w": -2460.24,
      "house_w": 2671.16
    },
    "battery": {
      "soc_percent": 38.67,
      "current_a": 5.72,
      "voltage_v": 51.88,
      "temp_c": 29.68,
      "case_temp_c": 21.13
    }
  }
}
```
<!-- /guide -->

From now on, hops know the reading only as system 100030. They resolve it to SN00000030 through the pairs Hopwake learned, so the reading stays on one journey.

### 6. Kafka again, by asset ID

The service writes a `SeriesPoint` to `series.points`, keyed by asset ID, in kWh rather than Wh. The tap reads the asset ID from the payload and names it as an alias:

<!-- guide:rule hop=kafka:series.points -->
```yaml
  - name: time-series points, by asset ID
    kind: kafka
    match: series.points
    device_field: asset_id
    device_alias: assetId
    as_type: telemetry.measurements.Measurement
    format: protobuf
    proto: {path: protos, type: telemetry.series.SeriesPoint}
    time_field: time
```
<!-- /guide -->

<!-- guide:payload hop=kafka:series.points -->
```json
{
  "asset_id": 100030,
  "battery_charge_kwh": 0.08475,
  "battery_current_a": 5.72,
  "battery_discharge_kwh": 0.05715,
  "battery_voltage_v": 51.88,
  "case_temp_c": 21.13,
  "grid_export_kwh": 0.07428,
  "grid_import_kwh": 0.03735,
  "house_kwh": 0.11736,
  "mode": 2,
  "pv_kwh": 0.19025,
  "soc_percent": 38.67,
  "time": "1795321210"
}
```
<!-- /guide -->

### 7. The time-series store

The Python ingest writes the point and marks it with the asset ID; the payload is the row as stored:

<!-- guide:payload hop=hook:series.stored -->
```json
{
  "key": "100030",
  "message_type": "telemetry.series.SeriesPoint",
  "time": "2026-11-22T04:20:10Z",
  "data": {
    "asset_id": 100030,
    "time": "1795321210",
    "mode": 2,
    "house_kwh": 0.11736,
    "pv_kwh": 0.19025,
    "grid_import_kwh": 0.03735,
    "grid_export_kwh": 0.07428,
    "battery_charge_kwh": 0.08475,
    "battery_discharge_kwh": 0.05715,
    "soc_percent": 38.67,
    "battery_current_a": 5.72,
    "battery_voltage_v": 51.88,
    "case_temp_c": 21.13
  }
}
```
<!-- /guide -->

### 8. Served by the measurements API

The Rust API serves the reading to whoever asks. Its hook marks a reading served only the first time:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "data": {
    "battery": {
      "case_temp_c": 21.13,
      "current_a": 5.72,
      "soc_percent": 38.67,
      "temp_c": 29.68,
      "voltage_v": 51.88
    },
    "counters": {
      "battery_charge_wh": 84.75,
      "battery_discharge_wh": 57.15,
      "grid_export_wh": 74.28,
      "grid_import_wh": 37.35,
      "house_wh": 117.36,
      "pv_wh": 190.25
    },
    "measured_at": "2026-11-22T04:20:10.118Z",
    "mode": 2,
    "power": {
      "battery_w": 1297.17,
      "grid_w": -2460.24,
      "house_w": 2671.16,
      "pv_w": 4920.17
    }
  },
  "measurement_time": "2026-11-22T04:20:10.118Z",
  "message_type": "telemetry.measurements.Measurement",
  "serial": "SN00000030",
  "serverTime": "2026-11-22T04:20:10.126016Z"
}
```
<!-- /guide -->

### 9. Served to the apps

The .NET dashboard API passes readings on to the owner's app:

<!-- guide:payload hop=hook:dashboardapi.served -->
```json
{
  "message_type": "telemetry.measurements.Measurement",
  "measurement_time": "2026-11-22T04:20:10.118Z",
  "data": {
    "mode": 2,
    "power": {
      "pv_w": 4920.17,
      "grid_w": -2460.24,
      "house_w": 2671.16,
      "battery_w": 1297.17
    },
    "battery": {
      "temp_c": 29.68,
      "current_a": 5.72,
      "voltage_v": 51.88,
      "case_temp_c": 21.13,
      "soc_percent": 38.67
    },
    "counters": {
      "pv_wh": 190.25,
      "house_wh": 117.36,
      "grid_export_wh": 74.28,
      "grid_import_wh": 37.35,
      "battery_charge_wh": 84.75,
      "battery_discharge_wh": 57.15
    },
    "measured_at": "2026-11-22T04:20:10.118Z"
  }
}
```
<!-- /guide -->

### 10. Served to the reports API

The Node reports backend serves a partner a summary in kWh:

<!-- guide:payload hop=hook:reports.served -->
```json
{
  "time": "2026-11-22T04:20:10Z",
  "consumptionKwh": 0.11736,
  "generationKwh": 0.19025,
  "batteryPercent": 38.67
}
```
<!-- /guide -->

The device page draws the same route and how many readings reached each hop; the verdict states it in one sentence:

<!-- guide:screenshot name=device alt="The device page for SN00000030: every reading arrives, drawn hop by hop from the device to the reports API" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/mqtt-kafka-device-dark.png">
  <img alt="The device page for SN00000030: every reading arrives, drawn hop by hop from the device to the reports API" src="img/mqtt-kafka-device-light.png" width="900">
</picture>
<!-- /guide -->

<!-- guide:verdict device=SN00000030 -->
> SN00000030: readings reach every hop, 12.7s from first to last.
<!-- /guide -->

## How each service changes the fields

Because a watched device's payload arrives at every hop, Hopwake pairs the copies of the same reading on each edge and proposes how the fields follow from the hop before. Three edges where a service really changes them:

**Latest readings to series points:** the service converts Wh to kWh and renames fields.

<!-- guide:mapping from=hook:latest.stored to=kafka:series.points -->
From 70 paired readings of 2 watched devices:

| Field at `kafka:series.points` | Proposed from `hook:latest.stored` | Kind |
| --- | --- | --- |
| `battery_charge_kwh` | `data.counters.battery_charge_wh * 0.001` | scale |
| `battery_current_a` | `data.battery.current_a` | equal |
| `battery_discharge_kwh` | `data.counters.battery_discharge_wh * 0.001` | scale |
| `battery_voltage_v` | `data.battery.voltage_v` | equal |
| `case_temp_c` | `data.battery.case_temp_c` | equal |
| `grid_export_kwh` | `data.counters.battery_discharge_wh * 0.001296` | scale |
| `grid_import_kwh` | `data.counters.battery_discharge_wh * 0.000673` | scale |
| `house_kwh` | `data.counters.grid_export_wh * 0.00153` | scale |
| `mode` | `data.mode` | equal |
| `pv_kwh` | `data.counters.pv_wh * 0.001` | scale |
| `soc_percent` | `data.battery.soc_percent` | equal |

Not passed on: `data.battery.temp_c`, `data.counters.grid_import_wh`, `data.counters.house_wh`, `data.measured_at`, `data.power.battery_w`, `data.power.grid_w`, `data.power.house_w`, `data.power.pv_w`, and 3 more.

Added at this hop: `asset_id`, `time`.
<!-- /guide -->

**The time-series store to the API:** the API serves Wh again, from kWh in the store.

<!-- guide:mapping from=hook:series.stored to=hook:api.served -->
From 70 paired readings of 2 watched devices:

| Field at `hook:api.served` | Proposed from `hook:series.stored` | Kind |
| --- | --- | --- |
| `assetId` | `data.asset_id` | equal |
| `data.asset_id` | `data.asset_id` | equal |
| `data.battery_charge_kwh` | `data.battery_charge_kwh` | equal |
| `data.battery_current_a` | `data.battery_current_a` | equal |
| `data.battery_discharge_kwh` | `data.battery_discharge_kwh` | equal |
| `data.battery_voltage_v` | `data.battery_voltage_v` | equal |
| `data.case_temp_c` | `data.case_temp_c` | equal |
| `data.grid_export_kwh` | `data.grid_export_kwh` | equal |
| `data.grid_import_kwh` | `data.grid_import_kwh` | equal |
| `data.house_kwh` | `data.house_kwh` | equal |
| `data.mode` | `data.mode` | equal |
| `data.pv_kwh` | `data.pv_kwh` | equal |
| `data.soc_percent` | `data.soc_percent` | equal |
| `data.time` | `data.time` | equal |
| `time` | `time` | equal |

Not passed on: `key`, `message_type`.

Added at this hop: `data.battery.case_temp_c`, `data.battery.current_a`, `data.battery.soc_percent`, `data.battery.temp_c`, `data.battery.voltage_v`, `data.counters.battery_charge_wh`, `data.counters.battery_discharge_wh`, `data.counters.grid_export_wh`, and 12 more.
<!-- /guide -->

**The app to the reports API:** the reports keeps three numbers.

<!-- guide:mapping from=hook:dashboardapi.served to=hook:reports.served -->
From 4 paired readings of 1 watched device:

| Field at `hook:reports.served` | Proposed from `hook:dashboardapi.served` | Kind |
| --- | --- | --- |
<!-- /guide -->

Confirm a proposal on the mapping page and it becomes part of the project's mappings.

<!-- guide:screenshot name=mappings alt="The mapping page: for each edge, the fields at the later hop and the expression they follow from" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/mqtt-kafka-mappings-dark.png">
  <img alt="The mapping page: for each edge, the fields at the later hop and the expression they follow from" src="img/mqtt-kafka-mappings-light.png" width="900">
</picture>
<!-- /guide -->

## Break it

The scenario plants these faults, 150 seconds after the start. What Hopwake says about each, on the fleet and device pages:

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `SN00000036` | silent | SN00000036: no readings on this channel since 04:16:10 UTC. |
| `SN00000041` | stopped | SN00000041: readings stop at device link. 47 readings since 04:16:16 UTC reached device:device.sent and never arrived at mqtt:fleet/+/telemetry. |
| `SN00000042` | stopped | SN00000042: readings stop at mqtt-kafka-bridge. 45 readings since 04:16:22 UTC reached mqtt:fleet/+/telemetry and never arrived at kafka:device.measurements. |
| `SN00000043` | stopped | SN00000043: readings stop at measurements-service. 46 readings since 04:16:18 UTC reached kafka:device.measurements and never arrived at hook:measurements-service.received. They could not be read at kafka:device.measurements: decode Measurement: required field counters not set. |
| `SN00000044` | stopped | SN00000044: readings stop at measurements-service. 47 readings since 04:16:15 UTC reached kafka:device.measurements and never arrived at hook:measurements-service.received. They could not be read at kafka:device.measurements: unknown message type telemetry.measurements.MeasurementV2. |
| `SN00000045` | stopped | SN00000045: readings stop at measurements-service. 65 readings since 04:14:46 UTC reached hook:latest.stored and never arrived at kafka:series.points. |
| `SN00000046` | stopped | SN00000046: readings stop at series-ingest. 45 readings since 04:16:25 UTC reached kafka:series.points and never arrived at hook:series.stored. |
| `SN00000050` | unknown | SN00000050: no readings on this channel, ever. |
| `SN00000051` | unknown | SN00000051: no readings on this channel, ever. |
| `WBSN00000036` | silent | WBSN00000036: no readings on this channel since 04:16:06 UTC. |
| `WBSN00000037` | silent | WBSN00000037: no readings on this channel since 04:16:10 UTC. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `SN00000036` | loses its connection: it and its meter go silent |
| `SN00000037` | its meter goes offline: the meter alone is silent |
| `SN00000041` | sends, but its readings never reach the broker; only its own marks show it |
| `SN00000042` | the bridge drops its messages (`BRIDGE_FAULT_DROP_DEVICES`) |
| `SN00000043` | new firmware leaves out a required field |
| `SN00000044` | new firmware sends a message type the protos do not know |
| `SN00000045` | has no asset ID in the asset registry, from the start |
| `SN00000046` | the time-series ingest skips its system (`SERIES_FAULT_SKIP_ASSETS`) |
| `SN00000050`, `SN00000051` | listed in the fleet but never switched on |

And what the team's webhook received, one message per cause, once each stop had lasted two minutes:

<!-- guide:alerts -->
| Event | Devices | Where readings stop | Reason |
| --- | --- | --- | --- |
| stopped | `SN00000045` | measurements-service |  |
| stopped | `SN00000036`, `WBSN00000037` | silent |  |
| stopped | `SN00000041` | device link |  |
| stopped | `SN00000042` | mqtt-kafka-bridge |  |
| stopped | `SN00000043` | measurements-service | Readings break the schema at kafka:device.measurements: decode Measurement: required field counters not set |
| stopped | `SN00000044` | measurements-service | Readings break the schema at kafka:device.measurements: unknown message type telemetry.measurements.MeasurementV2 |
| stopped | `SN00000046` | series-ingest |  |
<!-- /guide -->

Read them against the planted faults: each one names the place readings stop and, where Hopwake knows it, why.

A stopped device's page shows where and why, with what changed in the payload's shape:

<!-- guide:screenshot name=stopped alt="The device page for SN00000043: readings cannot be read at the measurements topic because a required field is missing; the payload shape changed at MQTT" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/mqtt-kafka-stopped-dark.png">
  <img alt="The device page for SN00000043: readings cannot be read at the measurements topic because a required field is missing; the payload shape changed at MQTT" src="img/mqtt-kafka-stopped-light.png" width="900">
</picture>
<!-- /guide -->

## Make it yours

To follow your own pipeline, you change configuration, not code:

1. **A rules file** (`docs/rules.md`): your project name, a source per topic you want followed, and the route a reading should take. Copy `reference/mqtt-kafka/rules.yaml` and change the topics and fields.
2. **A tap** pointed at your broker and Kafka with read-only credentials (`docs/tap.md`).
3. **A hook** in each service whose hops no tap can see (`docs/hooks.md`): one call per reading stored or served, and the payload if you want mappings.
4. **A fleet list** of the devices that should report, so a device that never does is a problem, not an absence.
5. **Alerts** where your team wants them (`docs/alerts.md`).

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/mqtt-kafka/compose.yaml down -v
```

## Troubleshooting

- **The fleet page is empty.** The tap needs about a minute to see every device. Check it with `docker compose -f deploy/compose.yaml logs tap`.
- **The served hops are missing.** The apps and the reports ask only for some systems (`CLIENT_DASHBOARD_ASSETS`, `CLIENT_REPORT_ASSETS` in the scenario's Compose file); other devices stop, correctly, at the API.
- **No payloads at the hooks.** A hook sends a payload only for a watched device, and only once it has read the capture list (every 5 seconds).

## Next steps

- [How Hopwake works](../architecture.md): taps, hooks, journey IDs and the store.
- [The rules file](../rules.md) and [the hook contract](../hooks.md).
- The other scenarios in [the guides](README.md).
