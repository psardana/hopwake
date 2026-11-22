# MQTT and Kafka pipeline

A fleet of devices reporting over MQTT 5, and the Kafka services behind
them in five languages. Hopwake follows a measurement from the
device to the owner's app and a partner's reports, across the point where
it stops being known by the device's serial and becomes known by the
asset ID from the asset registry.

```
devices ──► MQTT 5 ──► mqtt-kafka-bridge ──► device.measurements ──► measurements-service ──► series.points
 fleet/{serial}/telemetry                                                  (Java, latest readings)       (by asset ID)
                                         └──► device.all ──► type-router ──► device.status, device.meter

series.points ──► series-ingest ──► time-series store ──► measurements-api ──► dashboard-api ──► apps
                  (Python)                     │          (Rust)          └─► reports-api ──► reports API
                                               └──► daily-slices (Go)        (.NET)   (Node)
```

- Devices send Protobuf (proto2, `protos/`) over MQTT 5, with the
  message type and serial as user properties (`MessageType`,
  `DeviceSerial`). Devices 20 to 41 run firmware with the C hook and mark
  their own sends on `fleet/{serial}/marks`.
- The bridge routes by message type: measurements to their own topic,
  everything else to `device.all`, which the type router splits into status
  changes and meter values.
- The measurements service keeps latest readings by serial and writes a
  `SeriesPoint` keyed by the asset ID (`record-map.yaml`,
  `assets.csv`). Its last-values hook teaches Hopwake each
  serial-to-asset-ID pair, so the later hops, which only know the asset
  ID, land on the serial's journey.
- 18 devices report a meter behind them; the profiles in `profiles/`
  make each meter a device of its own, judged through its device.
- The daily-slices job sums how much each counter grew per asset and
  "day" (one minute here) and marks each slice with the readings it was
  made from.

Each service marks what it handles with Hopwake's hook in its own language:
`measurements-service` (Java, Spring Boot starter), `series-ingest` (Python),
`measurements-api` (Rust), `dashboard-api` (.NET), `reports-api` (Node).
Their sources and tests are in `services/`.

## Run it with Hopwake

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/mqtt-kafka/compose.yaml up -d --build
HOPWAKE_RULES=../reference/mqtt-kafka/rules.yaml HOPWAKE_PROTOS=../reference/mqtt-kafka/protos \
HOPWAKE_PROFILES=../reference/mqtt-kafka/profiles HOPWAKE_FLEET=../reference/mqtt-kafka/fleet.txt \
HOPWAKE_NETWORK=hopwake-mqtt-kafka_default \
  docker compose -f deploy/compose.yaml up -d --build
scripts/check-scenario.sh reference/mqtt-kafka/checks.env
```

Open http://localhost:8090 and sign in as `owner@hopwake.test` (password
`hopwake-owner`). The hooks send the test token `hopwake-dev-tap`
(`HOPWAKE_HOOK_TOKEN` to change it).

## Faults

Always on, from `sim.yaml`, 150 seconds in:

| Device | What happens |
| --- | --- |
| SN00000036 | Loses its connection: silent, and so is its meter |
| SN00000037 | Its meter goes offline: that meter alone is silent |
| SN00000041 | Sends, but its readings never reach the broker; only its own marks show it |
| SN00000043 | New firmware leaves out a required field: the measurement no longer decodes |
| SN00000044 | New firmware sends a message type the protos do not know |
| SN00000045 | Has no asset ID in the asset registry, from the start: stops at the measurements service |

Set when starting the pipeline, with `FAULT_AFTER` (for example `150s`):

| Setting | What happens |
| --- | --- |
| `BRIDGE_FAULT_DROP_DEVICES=SN00000042` | The bridge drops that device's messages |
| `SERIES_FAULT_SKIP_ASSETS=100046` | The series ingest skips that asset |
| `ROUTER_FAULT_UNROUTE_TYPES=telemetry.meter` | The type router stops routing meter values: every meter channel stops |

## Shared checks

`checks.env` runs checks 1, 2, 4 and 7 (`scripts/check-scenario.sh`). The
pipeline has no schema versions, dead letters or registry, so 3, 5 and 6 do
not apply.
