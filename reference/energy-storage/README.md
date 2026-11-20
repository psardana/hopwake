# Energy-storage pipeline

A fleet of home energy-storage systems and the backend behind it, with
services in five languages. Hopwake follows a measurement from the
controller to the owner's app and a partner's portal, across the point where
it stops being known by the controller's serial and becomes known by the
system ID from master data.

```
controllers ──► MQTT 5 ──► mqtt-kafka-bridge ──► device.measurements ──► measurements-service ──► series.points
 fleet/{serial}/telemetry                                                  (Java, last values)       (by system ID)
                                         └──► device.all ──► type-router ──► device.status, device.wallbox

series.points ──► tsdb-ingest ──► time-series store ──► measurements-api ──► app-proxy ──► apps
                  (Python)                     │          (Rust)          └─► portal-backend ──► partner portal
                                               └──► daily-slices (Go)        (.NET)   (Node)
```

- Controllers send Protobuf (proto2, `protos/`) over MQTT 5, with the
  message type and serial as user properties (`MessageType`,
  `DeviceSerial`). Devices 20 to 41 run firmware with the C hook and mark
  their own sends on `fleet/{serial}/marks`.
- The bridge routes by message type: measurements to their own topic,
  everything else to `device.all`, which the type router splits into status
  changes and wallbox values.
- The measurements service keeps last values by serial and writes a
  `SeriesPoint` keyed by the system ID (`record-map.yaml`,
  `master-data.csv`). Its last-values hook teaches Hopwake each
  serial-to-system-ID pair, so the later hops, which only know the system
  ID, land on the serial's journey.
- 18 controllers report a wallbox behind them; the profiles in `profiles/`
  make each wallbox a device of its own, judged through its controller.
- The daily-slices job sums how much each counter grew per system and
  "day" (one minute here) and marks each slice with the readings it was
  made from.

Each service marks what it handles with Hopwake's hook in its own language:
`measurements-service` (Java, Spring Boot starter), `tsdb-ingest` (Python),
`measurements-api` (Rust), `app-proxy` (.NET), `portal-backend` (Node).
Their sources and tests are in `services/`.

## Run it with Hopwake

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/energy-storage/compose.yaml up -d --build
HOPWAKE_RULES=../reference/energy-storage/rules.yaml HOPWAKE_PROTOS=../reference/energy-storage/protos \
HOPWAKE_PROFILES=../reference/energy-storage/profiles HOPWAKE_FLEET=../reference/energy-storage/fleet.txt \
HOPWAKE_NETWORK=hopwake-energy-storage_default \
  docker compose -f deploy/compose.yaml up -d --build
scripts/check-scenario.sh reference/energy-storage/checks.env
```

Open http://localhost:8090 and sign in as `owner@hopwake.test` (password
`hopwake-owner`). The hooks send the test token `hopwake-dev-tap`
(`HOPWAKE_HOOK_TOKEN` to change it).

## Faults

Always on, from `sim.yaml`, 150 seconds in:

| Device | What happens |
| --- | --- |
| EMS0000036 | Loses its connection: silent, and so is its wallbox |
| EMS0000037 | Its wallbox goes offline: that wallbox alone is silent |
| EMS0000041 | Sends, but its readings never reach the broker; only its own marks show it |
| EMS0000043 | New firmware leaves out a required field: the measurement no longer decodes |
| EMS0000044 | New firmware sends a message type the protos do not know |
| EMS0000045 | Has no system ID in master data, from the start: stops at the measurements service |

Set when starting the pipeline, with `FAULT_AFTER` (for example `150s`):

| Setting | What happens |
| --- | --- |
| `BRIDGE_FAULT_DROP_DEVICES=EMS0000042` | The bridge drops that controller's messages |
| `TSDB_FAULT_SKIP_SYSTEMS=100046` | The TSDB ingest skips that system |
| `ROUTER_FAULT_UNROUTE_TYPES=energy.wallbox` | The type router stops routing wallbox values: every wallbox channel stops |

## Shared checks

`checks.env` runs checks 1, 2, 4 and 7 (`scripts/check-scenario.sh`). The
pipeline has no schema versions, dead letters or registry, so 3, 5 and 6 do
not apply.
