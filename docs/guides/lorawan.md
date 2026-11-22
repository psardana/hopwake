# Follow a LoRaWAN reading from the radio to a dashboard

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/lorawan`](../../reference/lorawan/)

Ten battery sensors send a temperature, humidity and battery reading every five seconds over LoRaWAN. Three gateways hear them, each sensor by one to three gateways, and forward every frame to a ChirpStack network server through its gateway bridge. ChirpStack checks each frame's signature, decrypts it, decodes the payload and publishes it on its MQTT integration. An application stores each sensor's latest reading, a readings API serves it, and a dashboard shows it.

In this guide we follow **one real reading** of one sensor from the gateways to the dashboard, see how Hopwake knows a sensor at the gateways, where only its network address is on the air, and then look at three faults: a sensor the network server refuses, one the application drops, and one that falls silent.

**What you'll learn**

- how the tap reads a gateway's frame header, without the keys to its payload;
- how the network server's own events teach Hopwake which network address belongs to which sensor, with no hook;
- how a frame several gateways heard is still one reading;
- how a frame the network server refuses shows as a stop at the network server, not a silent sensor.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the LoRaWAN scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The LoRaWAN pipeline and where Hopwake watches it
  accDescr: Sensors send frames over the radio to three gateways; a gateway bridge publishes each frame on MQTT; ChirpStack checks, decrypts and decodes it and publishes it on its integration topic; an application stores it, a readings API serves it and a dashboard shows it. The tap reads both MQTT topics; hooks mark the application, the API and the dashboard.
  S[Sensors<br/>sensor-01 … sensor-10] -. radio .-> G[Gateways<br/>1 to 3 per sensor]
  G -->|Semtech UDP| B[gateway bridge]
  B --> M1[(Broker<br/>eu868/gateway/+/event/up)]
  M1 --> NS[ChirpStack<br/>network server]
  NS --> M2[(Broker<br/>application/+/device/+/event/up)]
  M2 --> A[application]
  A --> DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> A & API & DSH
  T{{Hopwake tap}} -. reads .-> M1
  T -. reads .-> M2
```

## Before you begin

- Docker with Compose, and about 3 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/lorawan/compose.yaml up -d --build
HOPWAKE_RULES=../reference/lorawan/rules.yaml HOPWAKE_FLEET=../reference/lorawan/fleet.txt \
HOPWAKE_NETWORK=hopwake-lorawan_default \
  docker compose -f deploy/compose.yaml up -d --build
```

The scenario sets ChirpStack up on its first start: a device profile with the sensors' payload decoder, an application, the gateways, and the sensors with their session keys. ChirpStack's own console is at <http://localhost:8080> (user `admin`, password `admin`).

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the LoRaWAN pipeline: ten sensors and the ones that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/lorawan-fleet-dark.png">
  <img alt="Hopwake's fleet page for the LoRaWAN pipeline: ten sensors and the ones that need attention" src="img/lorawan-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch two sensors:

```bash
for d in 70b3d57ed0000001 70b3d57ed0000002; do
  curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
    -d '{"minutes":60}' http://localhost:8090/api/devices/$d/watch
done
```

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Gateways (`mqtt:eu868/gateway/+/event/up`) | tap | receive | 0 ms |
| 2 | Network server (`mqtt:application/+/device/+/event/up`) | tap | receive | 227 ms |
| 3 | Application (`hook:store.stored`) | hook in app | store | 228 ms |
| 4 | Readings API (`hook:api.served`) | hook in readings-api | serve | 1757 ms |
| 5 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 1758 ms |
<!-- /guide -->

Every LoRaWAN frame carries a frame counter that the sensor counts up, and the network server passes it on. A reading is known by the sensor and that counter:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `lorawan` |
| device | `70b3d57ed0000001` |
| sequence number | `49` |
| **journey ID** | **`b56bd43361aa79a206c511613aedfa83`** |
<!-- /guide -->

### 1. The gateways

The gateway bridge publishes every frame a gateway heard, with the gateway's own view of it: signal strength, signal-to-noise ratio, frequency. The frame's payload is encrypted with keys only the network server and the application hold, and Hopwake never asks for them. `format: lorawan` reads the frame's header, which is not encrypted: the sensor's network address (`devAddr`), the frame counter and the port.

<!-- guide:rule hop=mqtt:eu868/gateway/+/event/up -->
```yaml
  - name: uplinks the gateways forwarded
    kind: mqtt
    match: eu868/gateway/+/event/up
    format: lorawan
    device_field: devAddr
    device_alias: devAddr
    seq_field: fCnt
```
<!-- /guide -->

What the tap reads from one frame:

<!-- guide:payload hop=mqtt:eu868/gateway/+/event/up -->
```json
{
  "devAddr": "26000001",
  "fCnt": 49,
  "fPort": 1,
  "frequency": 868100000,
  "gatewayId": "0016c001f0000001",
  "mType": "UnconfirmedDataUp",
  "rssi": -55,
  "snr": 9.5
}
```
<!-- /guide -->

A sensor heard by three gateways arrives three times, once per gateway. All three copies carry the same network address and frame counter, so they are the same journey: one reading, seen three times at this hop.

The network address is all the air carries, but the rest of the pipeline knows the sensor by its DevEUI. `device_alias: devAddr` says so: the tap looks the address up in the pairs Hopwake has learned, and a frame whose address it does not know yet is counted as unparsed, not lost.

### 2. The network server

ChirpStack publishes each frame it accepted, decrypted and decoded, on its integration topic. Its event names the sensor both ways, by DevEUI and by network address, so the tap learns the pair here (`teach_alias`). No service needs a hook for it, and the gateways' frames land on the sensor's journey from then on:

<!-- guide:rule hop=mqtt:application/+/device/+/event/up -->
```yaml
  - name: uplinks the network server decoded
    kind: mqtt
    match: application/+/device/+/event/up
    device_field: deviceInfo.devEui
    seq_field: fCnt
    teach_alias: {kind: devAddr, field: devAddr}
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:application/+/device/+/event/up -->
```json
{
  "adr": false,
  "confirmed": false,
  "data": "B8MuZA==",
  "deduplicationId": "23afdb8d-0b66-4214-b665-6e3b5296fc6c",
  "devAddr": "26000001",
  "deviceInfo": {
    "applicationId": "2cd88c13-e226-4a7e-b1ba-232f698113f0",
    "applicationName": "plant-sensors",
    "devEui": "70b3d57ed0000001",
    "deviceClassEnabled": "CLASS_A",
    "deviceName": "sensor-01",
    "deviceProfileId": "a23f9386-c0d6-4124-af92-1d81ef578d82",
    "deviceProfileName": "plant sensor",
    "tags": {},
    "tenantId": "52f14cd4-c6f1-4fbd-8f87-4025e1d49242",
    "tenantName": "ChirpStack"
  },
  "dr": 5,
  "fCnt": 49,
  "fPort": 1,
  "object": {
    "battery_percent": 100,
    "humidity_percent": 46,
    "temperature_c": 19.87
  },
  "regionConfigId": "eu868",
  "rxInfo": [
    {
      "context": "6dFrUA==",
      "crcStatus": "CRC_OK",
      "gatewayId": "0016c001f0000002",
      "gwTime": "2026-11-22T09:15:07.249487817+00:00",
      "location": {},
      "rssi": -70,
      "snr": 7.5,
      "uplinkId": 50005
    },
    {
      "context": "6dFpmQ==",
      "crcStatus": "CRC_OK",
      "gatewayId": "0016c001f0000001",
      "gwTime": "2026-11-22T09:15:07.249047565+00:00",
      "location": {},
      "rssi": -55,
      "snr": 9.5,
      "uplinkId": 2782
    }
  ],
  "time": "2026-11-22T09:15:07.249487817+00:00",
  "txInfo": {
    "frequency": 868100000,
    "modulation": {
      "lora": {
        "bandwidth": 125000,
        "codeRate": "CR_4_5",
        "spreadingFactor": 7
      }
    }
  }
}
```
<!-- /guide -->

### 3. Kept by the application

The application reads the integration topic, keeps each sensor's latest reading in a database, and marks it stored with Hopwake's Go hook, by DevEUI and frame counter:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "battery_percent": 100,
  "humidity_percent": 46,
  "temperature_c": 19.87
}
```
<!-- /guide -->

### 4. Served by the readings API

A small readings API serves a sensor's latest readings to whoever asks, and marks each reading it serves, the first time only:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "data": {
    "battery_percent": 100,
    "humidity_percent": 46,
    "temperature_c": 19.87
  },
  "device": "70b3d57ed0000001",
  "seq": 49,
  "time": "2026-11-22T09:15:07.249487817Z"
}
```
<!-- /guide -->

### 5. Shown on a dashboard

A dashboard asks the API for a sensor's latest readings and shows one tile per reading. Viewers keep four sensors' dashboards open, refreshed every 2 seconds. Both hops are on demand: a reading nobody asks for is never served, and Hopwake never counts that as a stop.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "70b3d57ed0000001",
  "time": "2026-11-22T09:15:07.249487817Z",
  "values": {
    "battery_percent": 100,
    "humidity_percent": 46,
    "temperature_c": 19.87
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=70b3d57ed0000001 -->
> 70b3d57ed0000001: readings reach every hop, 1.5s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for sensor 70b3d57ed0000001: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/lorawan-device-dark.png">
  <img alt="The device page for sensor 70b3d57ed0000001: its readings reach every hop" src="img/lorawan-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the network server changes the fields

<!-- guide:mapping from=mqtt:eu868/gateway/+/event/up to=mqtt:application/+/device/+/event/up -->
From 122 paired readings of 2 watched devices:

| Field at `mqtt:application/+/device/+/event/up` | Proposed from `mqtt:eu868/gateway/+/event/up` | Kind |
| --- | --- | --- |
| `devAddr` | `devAddr` | equal |
| `fCnt` | `fCnt` | equal |
| `fPort` | `fPort` | equal |
| `txInfo.frequency` | `frequency` | equal |

Not passed on: `gatewayId`, `mType`, `rssi`, `snr`.

Added at this hop: `adr`, `confirmed`, `data`, `deduplicationId`, `deviceInfo.applicationId`, `deviceInfo.applicationName`, `deviceInfo.devEui`, `deviceInfo.deviceClassEnabled`, and 16 more.
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `70b3d57ed0000005` | stopped | 70b3d57ed0000005: readings stop at app. 23 readings since 09:13:04 UTC reached mqtt:application/+/device/+/event/up and never arrived at hook:store.stored. |
| `70b3d57ed0000007` | stopped | 70b3d57ed0000007: readings stop at chirpstack. 23 readings since 09:13:05 UTC reached mqtt:eu868/gateway/+/event/up and never arrived at mqtt:application/+/device/+/event/up. |
| `70b3d57ed0000009` | silent | 70b3d57ed0000009: no readings on this channel since 09:13:01 UTC. |
<!-- /guide -->

| Sensor | What was planted |
| --- | --- |
| `70b3d57ed0000005` (sensor-05) | the application drops its readings |
| `70b3d57ed0000007` (sensor-07) | it signs its frames with a key the network server does not have, so ChirpStack refuses them |
| `70b3d57ed0000009` (sensor-09) | it stops sending |

<!-- guide:screenshot name=stopped alt="The device page for sensor 70b3d57ed0000007: its frames reach the gateways and stop at the network server" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/lorawan-stopped-dark.png">
  <img alt="The device page for sensor 70b3d57ed0000007: its frames reach the gateways and stop at the network server" src="img/lorawan-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A frame the network server refuses.** sensor-07's frames still reach all its gateways, with a good signal. ChirpStack checks each frame's signature against the sensor's session key, finds it wrong, and drops the frame. It says so only in its own log, at info level: none of the device sessions for that address gave a valid signature. Seen from the application, sensor-07 simply fell silent, like sensor-09. Hopwake sees the frames arrive at the gateways and never at the integration topic, so it says where they stop, and the two look different on the fleet page: one sensor stopped at the network server, one silent everywhere.

## Make it yours

Point one `mqtt` source at your gateway bridge's event topic with `format: lorawan` and `device_alias: devAddr`, and one at your network server's integration topic with `teach_alias: {kind: devAddr, field: devAddr}`. Then follow the readings to wherever your application keeps them ([rules file](../rules.md#lorawan-sources)). Sensors that join over the air get a new network address at each join; the network server's next uplink teaches the new pair.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/lorawan/compose.yaml down -v
```

## Next steps

- [Sparkplug B](sparkplug.md): another protocol whose namespace and payload Hopwake reads as they are.
- [MQTT and Kafka](mqtt-kafka.md): Protobuf over MQTT 5 and hooks in five languages.
