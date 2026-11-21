# Follow a sensor reading from a plant to its dashboard

**Level:** beginner · **Time:** about 20 minutes · **Scenario:** [`reference/`](../../reference/)

Sensors in two plants report temperature, pressure and vibration as JSON over MQTT 3.1.1. A bridge forwards the readings to Kafka, a Python normaliser converts them to the platform's own units, a Java aggregator computes per-site medians every minute, a Go recorder stores readings in Postgres, and a TypeScript API serves them to a dashboard.

In this guide we follow **one real reading** through every hop, see how Hopwake ties the hops together without any header, and break the pipeline in four ways that look very different: a reading lost, a field renamed by new firmware, a wrong unit conversion, and a value sent as text.

**What you'll learn**

- how a journey ID comes from a device's own sequence number, so MQTT 3.1.1 needs no headers;
- how Hopwake reads a service's own tracing spans as a hop;
- how one aggregate stands for many readings, and how Hopwake keeps track of them;
- how a confirmed mapping catches a service that converts a value wrongly, though nothing stops.

<!-- guide:captured -->
*Values captured from a run on 21 November 2026, the plant reference pipeline on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The plant telemetry pipeline and where Hopwake watches it
  accDescr: Sensors publish JSON over MQTT; a bridge forwards to Kafka; a normaliser converts units; an aggregator computes per-site medians; a recorder stores readings in Postgres; an API serves them. Taps read MQTT and Kafka; the recorder and the API mark their hops with hooks; the normaliser sends its own spans.
  S[Sensor<br/>dev-00001] -->|MQTT 3.1.1, JSON| M[(Broker<br/>plant/+/+/telemetry)]
  M --> B[bridge<br/>Go]
  B --> K1[(Kafka<br/>telemetry.raw)]
  K1 --> N[normaliser<br/>Python]
  N --> K2[(Kafka<br/>telemetry.normalized)]
  K2 --> R[recorder<br/>Go]
  R --> P[(Postgres)]
  P --> API[API<br/>TypeScript]
  K2 --> AG[aggregator<br/>Java]
  AG --> K3[(Kafka<br/>telemetry.site_minute)]
  T{{Hopwake tap}} -. reads .-> M
  T -. reads .-> K1
  T -. reads .-> K2
  T -. reads .-> K3
```

The tap reads MQTT and Kafka read-only. The recorder and the API mark their hops with Hopwake's hooks, because no tap can see a database write or an HTTP response. The normaliser already traces itself with OpenTelemetry, so Hopwake reads its spans as a hop of their own.

## Before you begin

- Docker with Compose, and about 4 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

Start 48 sensors (the fleet list expects 50, so two never report), with four faults planted:

```bash
DEVICES=48 INTERVAL=1s \
BRIDGE_FAULT_DEVICES=dev-00042 BRIDGE_FAULT_DROP=1 BRIDGE_FAULT_AFTER=150s \
FIRMWARE_RENAME_DEVICES=dev-00043 FIRMWARE_RENAME_AFTER=150s \
NORMALISER_FAULT_KELVIN_DEVICES=dev-00044 FIRMWARE_TEXT_PRESSURE_DEVICES=dev-00045 \
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
NORMALISER_OTEL_ENDPOINT=http://ingest:4319 NORMALISER_OTEL_DISABLED=false \
  docker compose -f reference/compose.yaml up -d --build
```

Start Hopwake beside it; the reference pipeline is its default:

```bash
docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The dashboard of the pipeline itself is at <http://localhost:8080>.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the plant pipeline: the route of hops and the devices that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plant-fleet-dark.png">
  <img alt="Hopwake's fleet page for the plant pipeline: the route of hops and the devices that need attention" src="img/plant-fleet-light.png" width="900">
</picture>
<!-- /guide -->

Watch a few sensors, so that every hop also sends what it holds of their readings:

```bash
for d in dev-00001 dev-00002 dev-00044 dev-00045; do
  curl -X POST -H 'Authorization: Bearer hopwake-dev-checks' -H 'Content-Type: application/json' \
    -d '{"minutes":60}' http://localhost:8090/api/devices/$d/watch
done
```

## Follow one reading

This is the reading we follow:

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | mqtt:plant/+/+/telemetry (`mqtt:plant/+/+/telemetry`) | tap | receive | 0 ms |
| 2 | kafka:telemetry.raw (`kafka:telemetry.raw`) | tap | receive | 9 ms |
| 3 | span:normaliser.process (`span:normaliser.process`) | the service's own trace span | transform | 9 ms |
| 4 | kafka:telemetry.normalized (`kafka:telemetry.normalized`) | tap | receive | 18 ms |
| 5 | hook:recorder.stored (`hook:recorder.stored`) | hook in recorder | store | 26 ms |
| 6 | hook:api.served (`hook:api.served`) | hook in api | serve | 1355 ms |
<!-- /guide -->

Every hop works out the same **journey ID** on its own. These sensors number their readings, so the ID is a SHA-256 over the project, the device and the sequence number, values every hop can see:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `reference` |
| device | `dev-00001` |
| sequence number | `284` |
| **journey ID** | **`284435d1c2402011689c4d2816bd24e0`** |
<!-- /guide -->

MQTT 3.1.1 has no headers, so nothing could carry a trace ID from the sensor. Hopwake does not need one.

### 1. The broker

The sensor publishes to `plant/{site}/{device}/telemetry`. The tap takes the device from the topic and the sequence number from the payload, and checks the payload against the declared schema:

<!-- guide:rule hop=mqtt:plant/+/+/telemetry -->
```yaml
  - name: raw readings from devices
    kind: mqtt
    match: plant/+/+/telemetry
    device_from_topic: plant/+/{device}/telemetry
    seq_field: seq
    schema: schemas/raw.json
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:plant/+/+/telemetry -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 102.57,
  "seq": 284,
  "site": "site-01",
  "temp_c": 25.81,
  "ts": "2026-11-21T06:18:56.931945419Z",
  "vibration_mm_s": 1.254
}
```
<!-- /guide -->

### 2. Kafka, after the bridge

The bridge forwards the payload unchanged to `telemetry.raw`:

<!-- guide:rule hop=kafka:telemetry.raw -->
```yaml
  - name: readings as the bridge forwards them
    kind: kafka
    match: telemetry.raw
    device_field: device_id
    seq_field: seq
    schema: schemas/raw.json
```
<!-- /guide -->

<!-- guide:payload hop=kafka:telemetry.raw -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 102.57,
  "seq": 284,
  "site": "site-01",
  "temp_c": 25.81,
  "ts": "2026-11-21T06:18:56.931945419Z",
  "vibration_mm_s": 1.254
}
```
<!-- /guide -->

### 3. The normaliser, by its own span

The normaliser traces each record it processes. Hopwake's ingest turns those spans into hop events, using the device and sequence number the span already carries; nothing in the normaliser was written for Hopwake.

### 4. Kafka, normalised

The normaliser renames the fields and converts the units: temperature to kelvin, pressure to pascal.

<!-- guide:rule hop=kafka:telemetry.normalized -->
```yaml
  - name: normalised readings
    kind: kafka
    match: telemetry.normalized
    device_field: device
    seq_field: seq
    schema: schemas/normalized.json
```
<!-- /guide -->

<!-- guide:payload hop=kafka:telemetry.normalized -->
```json
{
  "device": "dev-00001",
  "observed_at": "2026-11-21T06:18:56.931945419Z",
  "pressure_pa": 102570,
  "schema": "telemetry/v2",
  "seq": 284,
  "site": "site-01",
  "temperature_k": 298.96,
  "vibration_mm_s": 1.254
}
```
<!-- /guide -->

### 5. Stored in Postgres

The recorder writes the reading to the `readings` table and marks it with its hook, handing over the row as stored:

<!-- guide:payload hop=hook:recorder.stored -->
```json
{
  "device": "dev-00001",
  "observed_at": "2026-11-21T06:18:56.931945419Z",
  "pressure_pa": 102570,
  "seq": 284,
  "site": "site-01",
  "temperature_k": 298.96,
  "vibration_mm_s": 1.254
}
```
<!-- /guide -->

### 6. Served by the API

When the dashboard asks for this sensor's readings, the API serves them and marks each one, only the first time:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "seq": 284,
  "site": "site-01",
  "observed_at": "2026-11-21T06:18:56.931Z",
  "stored_at": "2026-11-21T06:18:56.950Z",
  "temperature_c": 25.81,
  "pressure_pa": 102570,
  "vibration_mm_s": 1.254
}
```
<!-- /guide -->

The verdict for this sensor:

<!-- guide:verdict device=dev-00001 -->
> dev-00001: readings reach every hop, 1.1s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-00001: every reading arrives, from the broker to the API" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plant-device-dark.png">
  <img alt="The device page for dev-00001: every reading arrives, from the broker to the API" src="img/plant-device-light.png" width="900">
</picture>
<!-- /guide -->

## One aggregate, many readings

The aggregator turns a minute of readings from a whole site into one median. That output stands for hundreds of readings from dozens of sensors; the aggregator says which in a header, and Hopwake keeps the link both ways. This is one the followed sensor's readings went into:

<!-- guide:aggregate -->
| Field | Value |
| --- | --- |
| made at | `kafka:telemetry.site_minute` (`median`) |
| key | `site-01` |
| window | 06:17:00 to 06:18:00 UTC |
| built from | 719 readings of 12 devices, read at `kafka:telemetry.normalized` |
| output | `{"site":"site-01","window_start":"2026-11-21T06:17:00Z","window_end":"2026-11-21T06:18:00Z","readings":719,"devices":12,"median_temperature_k":295.14,"median_pressure_pa":101270}` |
<!-- /guide -->

## How the normaliser changes the fields

From the paired readings of watched sensors, Hopwake proposes how the normaliser maps each field:

<!-- guide:mapping from=kafka:telemetry.raw to=kafka:telemetry.normalized -->
From 686 paired readings of 4 watched devices:

| Field at `kafka:telemetry.normalized` | Proposed from `kafka:telemetry.raw` | Kind |
| --- | --- | --- |
| `device` | `device_id` | equal |
| `observed_at` | `ts` | equal |
| `pressure_pa` | `pressure_kpa * 1000` | scale |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temperature_k` | `temp_c + 273.15` | offset |
| `vibration_mm_s` | `vibration_mm_s` | equal |

Added at this hop: `schema`.
<!-- /guide -->

This mapping is confirmed in the rules file (`mapping:` under the hop), so Hopwake now checks every watched reading against it.

<!-- guide:screenshot name=mappings alt="The mapping page: the normaliser's fields and the expressions they follow from" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plant-mappings-dark.png">
  <img alt="The mapping page: the normaliser's fields and the expressions they follow from" src="img/plant-mappings-light.png" width="900">
</picture>
<!-- /guide -->

## Break it

Four faults are planted. Two make readings stop; two do not, and are found anyway.

**Readings that stop**, on the fleet page:

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-00042` | stopped | dev-00042: readings stop at bridge. 120 readings since 06:16:50 UTC reached mqtt:plant/+/+/telemetry and never arrived at kafka:telemetry.raw. |
| `dev-00043` | stopped | dev-00043: the normaliser rejected 127 readings since 06:16:43 UTC: no field temp_c. |
| `dev-00048` | unknown | dev-00048: never seen at any hop. |
| `dev-00049` | unknown | dev-00049: never seen at any hop. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `dev-00042` | the bridge drops its readings, 150 seconds in |
| `dev-00043` | new firmware renames `temp_c` to `temperature`, 150 seconds in: the normaliser rejects it to the dead-letter topic |
| `dev-00048`, `dev-00049` | listed in the fleet but never started (48 sensors run, numbered from `dev-00000`) |

<!-- guide:screenshot name=stopped alt="The device page for dev-00042: readings stop at the bridge" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plant-stopped-dark.png">
  <img alt="The device page for dev-00042: readings stop at the bridge" src="img/plant-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A wrong conversion that stops nothing.** The normaliser converts `dev-00044`'s temperature with 272.65 instead of 273.15. Every reading arrives; the confirmed mapping catches it:

<!-- guide:finding device=dev-00044 -->
> The normaliser turned `temp_c` 24.54 into `temperature_k` 297.19 (reading 289); the confirmed mapping `temperature_k = temp_c + 273.15` expects 297.69. 225 of 225 watched readings broke it.
<!-- /guide -->

**A value sent as text.** `dev-00045`'s firmware sends `pressure_kpa` as a string. The normaliser parses it and passes it on, so the pipeline is healthy; the data is not what was declared:

<!-- guide:invalid device=dev-00045 -->
> At `kafka:telemetry.raw`, 232 readings broke the declared schema: pressure_kpa: got string, want number.
>
> At `mqtt:plant/+/+/telemetry`, 235 readings broke the declared schema: pressure_kpa: got string, want number.
<!-- /guide -->

## Make it yours

1. **A rules file** (`docs/rules.md`): copy `reference/journey-rules.yaml`, change the topics, where the device and the sequence number are, and the route.
2. **A tap** pointed at your broker and Kafka with read-only credentials (`docs/tap.md`).
3. **Hooks** where a service writes or serves (`docs/hooks.md`), or nothing at all if the service already traces with OpenTelemetry (`spans:` in the rules file).
4. **Mappings**: watch a few devices, read the proposals, and confirm the ones that are right; from then on, Hopwake checks values too.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/compose.yaml down -v
```

## Troubleshooting

- **The API hop is missing.** It appears only when someone asks for a sensor's readings: open the dashboard at <http://localhost:8080>, or `curl localhost:8080/api/devices/dev-00001/readings`.
- **No mapping finding for `dev-00044`.** Findings need the device watched and a few minutes of readings.
- **The normaliser's hop is missing.** It needs `NORMALISER_OTEL_DISABLED=false` and `NORMALISER_OTEL_ENDPOINT`, as in the start command.

## Next steps

- [Energy storage](energy-storage.md): Protobuf, hooks in five languages, and a device that changes its name halfway.
- [The rules file](../rules.md): sources, routes, mappings and spans.
