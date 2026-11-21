# Follow a measurement from a home battery to a partner's portal

**Level:** intermediate · **Time:** about 30 minutes · **Scenario:** [`reference/energy-storage`](../../reference/energy-storage/)

A fleet of home energy-storage systems reports over MQTT 5 in Protobuf. A bridge moves the readings to Kafka, a Java service keeps the last values, a Python service writes a time series, and a Rust API, a .NET app proxy and a Node partner portal serve them. Halfway along, the reading stops being known by the controller's serial and becomes known by a system ID from master data.

In this guide we follow **one real measurement** through all ten hops and look at what Hopwake sees at each one: the payload, the rule that reads it, and how the hop is tied to the same reading. Then we break the pipeline in seven ways and read what Hopwake says about each.

**What you'll learn**

- how a tap reads MQTT and Kafka from the side, and how a hook marks a hop inside a service;
- how every hop works out the same journey ID on its own, even after the device's name changes;
- how Hopwake says where readings stop and why, and tells a team by webhook;
- how payload samples let it propose how each service changes the fields.

<!-- guide:captured -->
*Values captured from a run on 21 November 2026, the energy-storage scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The energy-storage pipeline and where Hopwake watches it
  accDescr: Controllers publish over MQTT 5; a bridge moves readings to Kafka; services in Java, Python, Rust, .NET and Node store and serve them. Taps read MQTT and Kafka; hooks mark the hops inside services.
  C[Controller<br/>EMS0000030] -->|MQTT 5, Protobuf| B[(Broker<br/>fleet/+/telemetry)]
  B --> BR[mqtt-kafka-bridge]
  BR --> K1[(Kafka<br/>device.measurements)]
  K1 --> MS[measurements-service<br/>Java]
  MS --> K2[(Kafka<br/>series.points)]
  K2 --> TI[tsdb-ingest<br/>Python]
  TI --> API[measurements-api<br/>Rust]
  API --> AP[app-proxy<br/>.NET]
  API --> PB[portal-backend<br/>Node]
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
BRIDGE_FAULT_DROP_DEVICES=EMS0000042 TSDB_FAULT_SKIP_SYSTEMS=100046 FAULT_AFTER=150s \
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/energy-storage/compose.yaml up -d --build
```

Start Hopwake beside it:

```bash
HOPWAKE_RULES=../reference/energy-storage/rules.yaml HOPWAKE_PROTOS=../reference/energy-storage/protos \
HOPWAKE_PROFILES=../reference/energy-storage/profiles HOPWAKE_FLEET=../reference/energy-storage/fleet.txt \
HOPWAKE_NETWORK=hopwake-energy-storage_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner` (a test user of the local sign-in provider). After a minute the fleet page lists 50 controllers and wallboxes.

<!-- guide:screenshot name=fleet alt="The fleet page: each channel drawn as its route of hops, with the devices that need attention and where their readings stop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/energy-storage-fleet-dark.png">
  <img alt="The fleet page: each channel drawn as its route of hops, with the devices that need attention and where their readings stop" src="img/energy-storage-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch one controller, so that every hop also sends what it holds of each reading:

```bash
curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
  -d '{"minutes":60}' http://localhost:8090/api/devices/EMS0000030/watch
```

## Follow one reading

This is the reading we follow, and the ten hops it crossed:

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Controller (`device:device.sent`) | the device's own mark | send | 0 ms |
| 2 | MQTT (`mqtt:fleet/+/telemetry`) | tap | receive | 0 ms |
| 3 | Measurements topic (`kafka:device.measurements`) | tap | receive | 9 ms |
| 4 | Measurements service (`hook:measurements-service.received`) | hook in measurements-service | receive | 15 ms |
| 5 | Last values (`hook:lvc.stored`) | hook in measurements-service | store | 14 ms |
| 6 | Series points (`kafka:series.points`) | tap | receive | 22 ms |
| 7 | Time-series store (`hook:tsdb.stored`) | hook in tsdb-ingest | store | 173 ms |
| 8 | Measurements API (`hook:api.served`) | hook in measurements-api | serve | 1162 ms |
| 9 | App (`hook:appproxy.served`) | hook in app-proxy | serve | 1165 ms |
| 10 | Partner portal (`hook:portal.served`) | hook in portal-backend | serve | 6179 ms |
<!-- /guide -->

Every hop worked out the same **journey ID** on its own. Readings here carry no sequence number, so the ID is a SHA-256 over the project, the device, the message type and the device's own time, rounded down to the second (because the time-series store keeps only seconds):

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `energy-storage` |
| device | `EMS0000030` |
| message type | `energy.measurements.Measurement` |
| time, rounded down to `1s` | `2026-11-21T06:06:19Z` |
| **journey ID** | **`10629bc6f85af1c5272390353e040c41`** |
<!-- /guide -->

Any hop that can see those four values gets the same ID, without talking to any other hop. That is what lets Hopwake join hops it watches from the outside with hops marked from the inside.

### 1. The controller marks its own send

Newer firmware marks each send with Hopwake's C hook, on the controller's own topic `fleet/{serial}/marks`. It carries no payload: it only says "I sent the reading measured at this time". This is how Hopwake can later tell a reading lost between the device and the broker from a device that is switched off.

<!-- guide:rule hop=device:device.sent -->
```yaml
  - name: what the controllers say they sent
    kind: device
    match: device.sent
    topic: fleet/+/marks
    device_from_topic: fleet/{device}/marks
```
<!-- /guide -->

### 2. The broker: MQTT 5, Protobuf

The controller publishes to `fleet/EMS0000030/telemetry`, with the message type as an MQTT 5 user property. The tap subscribes read-only, takes the device from the topic, decodes the Protobuf by the type the property names, and finds the time in `measured_at`:

<!-- guide:rule hop=mqtt:fleet/+/telemetry -->
```yaml
  - name: controllers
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
    "case_temp_c": 29.01,
    "current_a": 6.14,
    "soc_percent": 48.78,
    "temp_c": 19.6,
    "voltage_v": 48.8
  },
  "counters": {
    "battery_charge_wh": 233.06,
    "battery_discharge_wh": 170.7,
    "grid_export_wh": 226.01,
    "grid_import_wh": 110.01,
    "house_wh": 342.07,
    "pv_wh": 567.49
  },
  "measured_at": "2026-11-21T06:06:19.966Z",
  "mode": 2,
  "power": {
    "battery_w": 2013.23,
    "grid_w": -2502.19,
    "house_w": 1502.58,
    "pv_w": 4445.42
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
    "case_temp_c": 29.01,
    "current_a": 6.14,
    "soc_percent": 48.78,
    "temp_c": 19.6,
    "voltage_v": 48.8
  },
  "counters": {
    "battery_charge_wh": 233.06,
    "battery_discharge_wh": 170.7,
    "grid_export_wh": 226.01,
    "grid_import_wh": 110.01,
    "house_wh": 342.07,
    "pv_wh": 567.49
  },
  "measured_at": "2026-11-21T06:06:19.966Z",
  "mode": 2,
  "power": {
    "battery_w": 2013.23,
    "grid_w": -2502.19,
    "house_w": 1502.58,
    "pv_w": 4445.42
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
  "measured_at": "2026-11-21T06:06:19.966Z",
  "mode": 2,
  "counters": {
    "house_wh": 342.07,
    "pv_wh": 567.49,
    "grid_import_wh": 110.01,
    "grid_export_wh": 226.01,
    "battery_charge_wh": 233.06,
    "battery_discharge_wh": 170.7
  },
  "power": {
    "pv_w": 4445.42,
    "battery_w": 2013.23,
    "grid_w": -2502.19,
    "house_w": 1502.58
  },
  "battery": {
    "soc_percent": 48.78,
    "current_a": 6.14,
    "voltage_v": 48.8,
    "temp_c": 19.6,
    "case_temp_c": 29.01
  }
}
```
<!-- /guide -->

### 5. Last values: where the name changes

The service stores the reading as the controller's last values, keyed by serial. It also looks up the system ID in its master data, because everything after this hop is keyed by system ID. Its hook **teaches** Hopwake that pair: the mark names both the serial and `systemId:100030`. The payload is the row it stored:

<!-- guide:payload hop=hook:lvc.stored -->
```json
{
  "serial": "EMS0000030",
  "message_type": "energy.measurements.Measurement",
  "measurement_time": "2026-11-21T06:06:19.966Z",
  "data": {
    "measured_at": "2026-11-21T06:06:19.966Z",
    "mode": 2,
    "counters": {
      "house_wh": 342.07,
      "pv_wh": 567.49,
      "grid_import_wh": 110.01,
      "grid_export_wh": 226.01,
      "battery_charge_wh": 233.06,
      "battery_discharge_wh": 170.7
    },
    "power": {
      "pv_w": 4445.42,
      "battery_w": 2013.23,
      "grid_w": -2502.19,
      "house_w": 1502.58
    },
    "battery": {
      "soc_percent": 48.78,
      "current_a": 6.14,
      "voltage_v": 48.8,
      "temp_c": 19.6,
      "case_temp_c": 29.01
    }
  }
}
```
<!-- /guide -->

From now on, hops know the reading only as system 100030. They resolve it to EMS0000030 through the pairs Hopwake learned, so the reading stays on one journey.

### 6. Kafka again, by system ID

The service writes a `SeriesPoint` to `series.points`, keyed by system ID, in kWh rather than Wh. The tap reads the system ID from the payload and names it as an alias:

<!-- guide:rule hop=kafka:series.points -->
```yaml
  - name: time-series points, by system ID
    kind: kafka
    match: series.points
    device_field: system_id
    device_alias: systemId
    as_type: energy.measurements.Measurement
    format: protobuf
    proto: {path: protos, type: energy.series.SeriesPoint}
    time_field: time
```
<!-- /guide -->

<!-- guide:payload hop=kafka:series.points -->
```json
{
  "battery_charge_kwh": 0.23306,
  "battery_current_a": 6.14,
  "battery_discharge_kwh": 0.1707,
  "battery_voltage_v": 48.8,
  "case_temp_c": 29.01,
  "grid_export_kwh": 0.22601,
  "grid_import_kwh": 0.11001,
  "house_kwh": 0.34207,
  "mode": 2,
  "pv_kwh": 0.56749,
  "soc_percent": 48.78,
  "system_id": 100030,
  "time": "1795241179"
}
```
<!-- /guide -->

### 7. The time-series store

The Python ingest writes the point and marks it with the system ID; the payload is the row as stored:

<!-- guide:payload hop=hook:tsdb.stored -->
```json
{
  "key": "100030",
  "message_type": "energy.series.SeriesPoint",
  "time": "2026-11-21T06:06:19Z",
  "data": {
    "system_id": 100030,
    "time": "1795241179",
    "mode": 2,
    "house_kwh": 0.34207,
    "pv_kwh": 0.56749,
    "grid_import_kwh": 0.11001,
    "grid_export_kwh": 0.22601,
    "battery_charge_kwh": 0.23306,
    "battery_discharge_kwh": 0.1707,
    "soc_percent": 48.78,
    "battery_current_a": 6.14,
    "battery_voltage_v": 48.8,
    "case_temp_c": 29.01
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
      "case_temp_c": 29.01,
      "current_a": 6.14,
      "soc_percent": 48.78,
      "temp_c": 19.6,
      "voltage_v": 48.8
    },
    "counters": {
      "battery_charge_wh": 233.06,
      "battery_discharge_wh": 170.7,
      "grid_export_wh": 226.01,
      "grid_import_wh": 110.01,
      "house_wh": 342.07,
      "pv_wh": 567.49
    },
    "measured_at": "2026-11-21T06:06:19.966Z",
    "mode": 2,
    "power": {
      "battery_w": 2013.23,
      "grid_w": -2502.19,
      "house_w": 1502.58,
      "pv_w": 4445.42
    }
  },
  "measurement_time": "2026-11-21T06:06:19.966Z",
  "message_type": "energy.measurements.Measurement",
  "serial": "EMS0000030",
  "serverTime": "2026-11-21T06:06:19.976553Z"
}
```
<!-- /guide -->

### 9. Served to the apps

The .NET app proxy passes readings on to the owner's app:

<!-- guide:payload hop=hook:appproxy.served -->
```json
{
  "message_type": "energy.measurements.Measurement",
  "measurement_time": "2026-11-21T06:06:19.966Z",
  "data": {
    "mode": 2,
    "power": {
      "pv_w": 4445.42,
      "grid_w": -2502.19,
      "house_w": 1502.58,
      "battery_w": 2013.23
    },
    "battery": {
      "temp_c": 19.6,
      "current_a": 6.14,
      "voltage_v": 48.8,
      "case_temp_c": 29.01,
      "soc_percent": 48.78
    },
    "counters": {
      "pv_wh": 567.49,
      "house_wh": 342.07,
      "grid_export_wh": 226.01,
      "grid_import_wh": 110.01,
      "battery_charge_wh": 233.06,
      "battery_discharge_wh": 170.7
    },
    "measured_at": "2026-11-21T06:06:19.966Z"
  }
}
```
<!-- /guide -->

### 10. Served to the partner portal

The Node portal backend serves a partner a summary in kWh:

<!-- guide:payload hop=hook:portal.served -->
```json
{
  "time": "2026-11-21T06:06:19Z",
  "consumptionKwh": 0.34207,
  "generationKwh": 0.56749,
  "batteryPercent": 48.78
}
```
<!-- /guide -->

The device page draws the same route and how many readings reached each hop; the verdict states it in one sentence:

<!-- guide:screenshot name=device alt="The device page for EMS0000030: every reading arrives, drawn hop by hop from the controller to the partner portal" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/energy-storage-device-dark.png">
  <img alt="The device page for EMS0000030: every reading arrives, drawn hop by hop from the controller to the partner portal" src="img/energy-storage-device-light.png" width="900">
</picture>
<!-- /guide -->

<!-- guide:verdict device=EMS0000030 -->
> EMS0000030: readings reach every hop, 1.2s from first to last.
<!-- /guide -->

## How each service changes the fields

Because a watched device's payload arrives at every hop, Hopwake pairs the copies of the same reading on each edge and proposes how the fields follow from the hop before. Three edges where a service really changes them:

**Last values to series points:** the service converts Wh to kWh and renames fields.

<!-- guide:mapping from=hook:lvc.stored to=kafka:series.points -->
From 481 paired readings of 3 watched devices:

| Field at `kafka:series.points` | Proposed from `hook:lvc.stored` | Kind |
| --- | --- | --- |
| `battery_charge_kwh` | `data.counters.battery_charge_wh * 0.001` | scale |
| `battery_current_a` | `data.battery.current_a` | equal |
| `battery_discharge_kwh` | `data.counters.battery_discharge_wh * 0.001` | scale |
| `battery_voltage_v` | `data.battery.voltage_v` | equal |
| `case_temp_c` | `data.battery.case_temp_c` | equal |
| `grid_export_kwh` | `data.counters.grid_export_wh * 0.001` | scale |
| `grid_import_kwh` | `data.counters.grid_import_wh * 0.001` | scale |
| `house_kwh` | `data.counters.house_wh * 0.001` | scale |
| `mode` | `data.mode` | equal |
| `pv_kwh` | `data.counters.pv_wh * 0.001` | scale |
| `soc_percent` | `data.battery.soc_percent` | equal |

Not passed on: `data.battery.temp_c`, `data.measured_at`, `data.power.battery_w`, `data.power.grid_w`, `data.power.house_w`, `data.power.pv_w`, `measurement_time`, `message_type`, and 1 more.

Added at this hop: `system_id`, `time`.
<!-- /guide -->

**The time-series store to the API:** the API serves Wh again, from kWh in the store.

<!-- guide:mapping from=hook:tsdb.stored to=hook:api.served -->
From 424 paired readings of 3 watched devices:

| Field at `hook:api.served` | Proposed from `hook:tsdb.stored` | Kind |
| --- | --- | --- |
| `data.battery.case_temp_c` | `data.case_temp_c` | equal |
| `data.battery.current_a` | `data.battery_current_a` | equal |
| `data.battery.soc_percent` | `data.soc_percent` | equal |
| `data.battery.voltage_v` | `data.battery_voltage_v` | equal |
| `data.counters.battery_charge_wh` | `data.battery_charge_kwh * 1000` | scale |
| `data.counters.battery_discharge_wh` | `data.battery_discharge_kwh * 1000` | scale |
| `data.counters.grid_export_wh` | `data.grid_export_kwh * 1000` | scale |
| `data.counters.grid_import_wh` | `data.grid_import_kwh * 1000` | scale |
| `data.counters.house_wh` | `data.house_kwh * 1000` | scale |
| `data.counters.pv_wh` | `data.pv_kwh * 1000` | scale |
| `data.mode` | `data.mode` | equal |

Not passed on: `data.system_id`, `data.time`, `key`, `message_type`, `time`.

Added at this hop: `data.battery.temp_c`, `data.battery_charge_kwh`, `data.battery_current_a`, `data.battery_discharge_kwh`, `data.battery_voltage_v`, `data.case_temp_c`, `data.grid_export_kwh`, `data.grid_import_kwh`, and 16 more.
<!-- /guide -->

**The app to the partner portal:** the portal keeps three numbers.

<!-- guide:mapping from=hook:appproxy.served to=hook:portal.served -->
From 234 paired readings of 2 watched devices:

| Field at `hook:portal.served` | Proposed from `hook:appproxy.served` | Kind |
| --- | --- | --- |
| `batteryPercent` | `data.battery.soc_percent` | equal |
| `consumptionKwh` | `data.counters.house_wh * 0.001` | scale |
| `generationKwh` | `data.counters.pv_wh * 0.001` | scale |

Not passed on: `data.battery.case_temp_c`, `data.battery.current_a`, `data.battery.temp_c`, `data.battery.voltage_v`, `data.counters.battery_charge_wh`, `data.counters.battery_discharge_wh`, `data.counters.grid_export_wh`, `data.counters.grid_import_wh`, and 8 more.

Added at this hop: `time`.
<!-- /guide -->

Confirm a proposal on the mapping page and it becomes part of the project's mappings.

<!-- guide:screenshot name=mappings alt="The mapping page: for each edge, the fields at the later hop and the expression they follow from" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/energy-storage-mappings-dark.png">
  <img alt="The mapping page: for each edge, the fields at the later hop and the expression they follow from" src="img/energy-storage-mappings-light.png" width="900">
</picture>
<!-- /guide -->

## Break it

The scenario plants these faults, 150 seconds after the start. What Hopwake says about each, on the fleet and device pages:

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `EMS0000036` | silent | EMS0000036: no readings on this channel since 05:49:51 UTC. |
| `EMS0000041` | stopped | EMS0000041: readings stop at device link. 177 readings since 05:51:31 UTC reached device:device.sent and never arrived at mqtt:fleet/+/telemetry. |
| `EMS0000042` | stopped | EMS0000042: readings stop at mqtt-kafka-bridge. 54 readings since 06:01:49 UTC reached mqtt:fleet/+/telemetry and never arrived at kafka:device.measurements. |
| `EMS0000043` | stopped | EMS0000043: readings stop at measurements-service. 84 readings since 05:59:19 UTC reached kafka:device.measurements and never arrived at hook:measurements-service.received. They could not be read at kafka:device.measurements: decode Measurement: required field counters not set. |
| `EMS0000044` | stopped | EMS0000044: readings stop at measurements-service. 83 readings since 05:59:22 UTC reached kafka:device.measurements and never arrived at hook:measurements-service.received. They could not be read at kafka:device.measurements: unknown message type energy.measurements.MeasurementV2. |
| `EMS0000045` | stopped | EMS0000045: readings stop at measurements-service. 84 readings since 05:59:19 UTC reached hook:lvc.stored and never arrived at kafka:series.points. |
| `EMS0000046` | stopped | EMS0000046: readings stop at tsdb-ingest. 53 readings since 06:01:54 UTC reached kafka:series.points and never arrived at hook:tsdb.stored. |
| `EMS0000050` | unknown | EMS0000050: no readings on this channel, ever. |
| `EMS0000051` | unknown | EMS0000051: no readings on this channel, ever. |
| `WBEMS0000036` | silent | WBEMS0000036: no readings on this channel since 05:49:50 UTC. |
| `WBEMS0000037` | silent | WBEMS0000037: no readings on this channel since 05:49:51 UTC. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `EMS0000036` | loses its connection: it and its wallbox go silent |
| `EMS0000037` | its wallbox goes offline: the wallbox alone is silent |
| `EMS0000041` | sends, but its readings never reach the broker; only its own marks show it |
| `EMS0000042` | the bridge drops its messages (`BRIDGE_FAULT_DROP_DEVICES`) |
| `EMS0000043` | new firmware leaves out a required field |
| `EMS0000044` | new firmware sends a message type the protos do not know |
| `EMS0000045` | has no system ID in master data, from the start |
| `EMS0000046` | the time-series ingest skips its system (`TSDB_FAULT_SKIP_SYSTEMS`) |
| `EMS0000050`, `EMS0000051` | listed in the fleet but never switched on |

And what the team's webhook received, one message per cause, once each stop had lasted two minutes:

<!-- guide:alerts -->
| Event | Devices | Where readings stop | Reason |
| --- | --- | --- | --- |
| stopped | `EMS0000045` | measurements-service |  |
| stopped | `EMS0000041` | device link |  |
| stopped | `EMS0000043` | measurements-service | Readings break the schema at kafka:device.measurements: decode Measurement: required field counters not set |
| stopped | `EMS0000044` | measurements-service | Readings break the schema at kafka:device.measurements: unknown message type energy.measurements.MeasurementV2 |
| stopped | `EMS0000036`, `WBEMS0000037` | silent |  |
| stopped | `EMS0000042` | mqtt-kafka-bridge |  |
| stopped | `EMS0000042` | mqtt-kafka-bridge |  |
| stopped | `EMS0000046` | tsdb-ingest |  |
<!-- /guide -->

Read them against the planted faults: each one names the place readings stop and, where Hopwake knows it, why.

A stopped device's page shows where and why, with what changed in the payload's shape:

<!-- guide:screenshot name=stopped alt="The device page for EMS0000043: readings cannot be read at the measurements topic because a required field is missing; the payload shape changed at MQTT" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/energy-storage-stopped-dark.png">
  <img alt="The device page for EMS0000043: readings cannot be read at the measurements topic because a required field is missing; the payload shape changed at MQTT" src="img/energy-storage-stopped-light.png" width="900">
</picture>
<!-- /guide -->

## Make it yours

To follow your own pipeline, you change configuration, not code:

1. **A rules file** (`docs/rules.md`): your project name, a source per topic you want followed, and the route a reading should take. Copy `reference/energy-storage/rules.yaml` and change the topics and fields.
2. **A tap** pointed at your broker and Kafka with read-only credentials (`docs/tap.md`).
3. **A hook** in each service whose hops no tap can see (`docs/hooks.md`): one call per reading stored or served, and the payload if you want mappings.
4. **A fleet list** of the devices that should report, so a device that never does is a problem, not an absence.
5. **Alerts** where your team wants them (`docs/alerts.md`).

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/energy-storage/compose.yaml down -v
```

## Troubleshooting

- **The fleet page is empty.** The tap needs about a minute to see every device. Check it with `docker compose -f deploy/compose.yaml logs tap`.
- **The served hops are missing.** The apps and the portal ask only for some systems (`CLIENT_APP_SYSTEMS`, `CLIENT_PORTAL_SYSTEMS` in the scenario's Compose file); other controllers stop, correctly, at the API.
- **No payloads at the hooks.** A hook sends a payload only for a watched device, and only once it has read the capture list (every 5 seconds).

## Next steps

- [How Hopwake works](../architecture.md): taps, hooks, journey IDs and the store.
- [The rules file](../rules.md) and [the hook contract](../hooks.md).
- The other scenarios in [the guides](README.md).
