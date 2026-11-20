# Hopwake

Follow one device's data through every hop of an IoT pipeline.

A reading leaves a sensor, crosses an MQTT broker, a bridge, Kafka, a few services that reshape and aggregate it, and finally reaches a dashboard or an API. When it does not arrive, finding where it stopped means reading broker logs, consumer offsets and service logs one by one. Hopwake records a small event each time a component sees a device's data and joins those events into a journey per device, including through transforms and aggregations.

The question it answers: **where is device X's data, and what happened to it on the way?**

## Status

Early work: it runs against its own reference pipeline, not yet against anyone else's.

| Phase | Goal | State |
| --- | --- | --- |
| 0. Validate | Reference pipeline with a simulated fleet, baseline with plain OpenTelemetry | Done |
| 1. Core journey | MQTT and Kafka taps, journey IDs, storage, a device journey view | Done |
| 2. Transforms and aggregates | Why a reading stopped, schemas and mappings, aggregates, readings followed to the portal | Done; the gate needs outside teams |
| 3. Real fleets, many formats | Protobuf sources named by a message-type header, routes per message type, readings followed across a change of device ID | Done for the first scenario |
| 4. Hooks in every language, a read-only tap | One hook contract in Go, Java (with a Spring Boot starter), Python, .NET, Rust, Node and C for devices; device marks over MQTT; a tap that needs only read rights | Built locally |
| 5. Device kinds, aggregates, registries | Device kinds and channels as configuration, devices behind a gateway, aggregated outputs judged against what their devices sent, a Confluent Schema Registry, one command for every check | Built locally |
| 6. Clouds, Sparkplug B, scale | AWS IoT Core with Kinesis and Azure IoT Hub with Event Hubs, also run once on each real cloud; Sparkplug B; one tap reading 20,000 Protobuf messages a second per side; mutual TLS; one resolver per payload format | Built locally; the real clouds run once |

## How it works

- **Beside the pipeline, never in it.** Passive taps read a copy of broker traffic, so nothing in the data path changes and nothing slows down if Hopwake is down.
- **Journey IDs are derived, not only propagated.** MQTT 3.1.1 has no headers, so a journey ID is computed from the device ID and its sequence number or timestamp. Any hop that still sees those fields computes the same ID on its own. A carried `traceparent` is used instead where a source is told to read one (`traceparent_from`).
- **The device is the index.** Storage is ordered by device and time, so a single device's history is one lookup.
- **Aggregates keep their inputs findable.** An aggregated value records its operator, key and window; its contributing devices are resolved when you ask.

See [docs/architecture.md](docs/architecture.md) and [docs/hop-event.md](docs/hop-event.md).

## Layout

| Path | What |
| --- | --- |
| `docs/` | Architecture and data model; the rules file (`rules.md`), the tap (`tap.md`), hooks (`hooks.md`), sign-in and access (`access.md`), and AWS IoT Core and Azure IoT Hub end to end (`clouds.md`) |
| `internal/journey/` | Journey IDs and the per-source rules file: where each source keeps the device and sequence number, and the expected route |
| `internal/hop/` | Hop events as OTLP spans whose trace ID is the journey ID |
| `internal/fleet/` | The list of devices that should report, so one that never does is a problem rather than absent |
| `internal/verdict/` | Decides, from the hops a device's readings reached, whether its data gets through, where it stops and why |
| `internal/shape/`, `internal/schema/` | Payload shapes and their drift; checks against declared JSON Schemas |
| `internal/mapping/` | Proposes how a service maps fields, from the same readings seen at two hops, and checks values |
| `internal/capture/` | Payloads of watched devices, redacted before they leave the tap or the hook |
| `pkg/hook/` | Hooks for hops a tap cannot see, such as a database write or an API response: Go, `java/` (with a Spring Boot starter), `python/`, `dotnet/`, `rust/`, `node/`, and `c/` for devices that mark their own sends. One contract, [docs/hooks.md](docs/hooks.md), checked by `scripts/check-hooks.sh` |
| `cmd/hookcheck/` | Stands in for Hopwake to check a hook on the wire |
| `internal/devmark/` | Reads the marks devices publish about their own sends |
| `cmd/tap/` | Passive MQTT and Kafka tap: hop events, shapes, schema checks, dead letters, aggregates, counters and its own health |
| `cmd/journey/` | Journey service and view: verdicts, shapes, watch mode, mappings and aggregates |
| `cmd/ingest/` | Turns spans from services that already trace into hop events |
| `cmd/journeyprobe/` | The Phase 0 prototype: compares two hops in memory |
| `deploy/` | Hopwake's own stack: tap, OpenTelemetry Collector, ClickHouse, journey service |
| `deploy/azure/` | Hopwake on Azure, always on, with both projects: Bicep, the VM's stacks, and `scripts/azure-live.sh` ([docs/azure-live.md](docs/azure-live.md)) |
| `reference/` | A self-contained IoT pipeline with a simulated fleet, used to develop and test Hopwake |
| `reference/qa/` | A broker and cluster locked down like a production one, to check the tap needs only read rights and to measure it (`scripts/qa-tap.sh`, also with Protobuf: `--protobuf reference/qa/protobuf`, and over mutual TLS: `--mtls`) |
| `reference/azure/` | A pipeline shaped like Azure IoT Hub routing to Event Hubs: devices on IoT Hub's MQTT topics, a route (`reference/hubroute`) onto the Event Hubs emulator with IoT Hub's system properties, and a Function-like consumer (`reference/ehstore`) that marks what it stores. `scripts/cloud-azure.sh` runs it once on real Azure |
| `reference/aws/` | A pipeline shaped like AWS IoT Core: devices over MQTT, an IoT Core rule (`reference/iotrule`) onto a Kinesis stream (kinesis-mock), and a Lambda-like consumer (`reference/kinstore`) that marks what it stores. `scripts/cloud-aws.sh` runs it once on real AWS |
| `reference/sparkplug/` | A Sparkplug B pipeline: edge nodes (`reference/sparksim`) with births, aliases and a rebirth, and a host application (`reference/sparkhost`) that writes device data to Kafka |
| `reference/energy-storage/` | A fleet of home energy-storage systems: Protobuf over MQTT 5, routing by message type, and services in Java, Python, Rust, .NET and Node, each with its own hook; a reading switches from the controller's serial to a system ID on the way, and wallboxes report through their controller |
| `reference/registry/` | A pipeline whose readings go through a Confluent Schema Registry, in Avro and Protobuf; `scripts/check-scenario.sh` runs the shared checks every scenario must pass |
| `reference/profiles/` | Device kinds as configuration: channels, cadence, and devices behind a gateway (`docs/rules.md`, "Device kinds") |

## Try it

The quickest way is the demo, which starts everything, breaks four devices in four different ways and shows how Hopwake explains each:

```bash
scripts/demo-phase-2.sh
```

Each phase has its own demo (`scripts/demo-phase-N.sh`); the latest, `scripts/demo-phase-6.sh`, runs the cloud and Sparkplug pipelines and the tap at fleet scale.

Or start the reference pipeline, then Hopwake next to it:

```bash
DEVICES=50 docker compose -f reference/compose.yaml up -d --build
docker compose -f deploy/compose.yaml up -d --build
```

Open the journey view at http://localhost:8090 and sign in with the local test user `owner@hopwake.test`, password `hopwake-owner` (see `docs/access.md`): the fleet, problems first, and for each device a verdict, the route and its recent readings. A project can also tell a team when a device stops, by e-mail, Teams, Slack or any webhook (`docs/alerts.md`).

Break one device at the bridge, then ask where its data stops:

```bash
DEVICES=50 BRIDGE_FAULT_DEVICES=dev-00042 BRIDGE_FAULT_DROP=1 \
  docker compose -f reference/compose.yaml up -d --no-deps bridge
curl -s localhost:8090/api/devices/dev-00042
```

```
dev-00042: readings stop at bridge. 17 readings since 10:03:48 UTC reached mqtt:plant/+/+/telemetry and never arrived at kafka:telemetry.raw.
```

No header was needed and nothing in the pipeline changed: the tap derives each reading's journey ID at every hop from the device and its sequence number.

| Endpoint | Returns |
| --- | --- |
| `GET :8090/api/fleet?window=15m` | Every device seen, plus every expected device from the fleet list, judged from the last time each hop saw it; problems first |
| `GET :8090/api/devices/{device}?window=15m` | Verdict, hop counts and the latest journeys of one device |
| `GET :8090/api/journeys/{journey_id}` | Every hop of one reading, with payloads for watched devices |
| `POST`, `DELETE :8090/api/devices/{device}/watch` | Start or stop watching a device |
| `GET :8090/api/capture` | The redact list and the devices watched now, for hooks sending payload samples |
| `GET :8090/api/mappings` | Proposed and confirmed field mappings per channel and edge |
| `GET :8090/api/windows?window=15m` | Aggregated outputs, with the devices missing from each |

How to describe a pipeline to Hopwake: [docs/rules.md](docs/rules.md).

## Checks

One command runs every check, locally, before changes land:

```bash
scripts/ci.sh            # Go format, modules, vet, tests (also with -race), builds,
                         # the page's script, shell syntax, Compose files, blocked
                         # words, and every hook in every language
scripts/ci.sh --quick    # the same with only the Go hook, about fifteen seconds
scripts/ci.sh --images   # also builds the Docker images
scripts/ci.sh --install-hook   # run --quick before every push from this clone
```

Each check writes its output to `bin/ci/`; the summary names the failed ones and their logs. Words that must not appear in files or commit messages are read, one per line, from `.git/info/blocked-words` when it exists. The hooks in other languages need their toolchains: Java 17+ with Maven, Python 3, .NET 10, Rust, Node 22+ and a C compiler.

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
