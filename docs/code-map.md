# Code map

Where things are in the repository, for contributors. For how the parts fit together, see [How it works](architecture.md).

| Path | What |
| --- | --- |
| `docs/` | How it works (`architecture.md`), the rules file, the tap, hooks, alerts, sign-in and access, managed clouds, the HTTP API, hop events, the walkthrough and the guides (`guides/`) |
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
| `cmd/tap/` | The read-only tap: MQTT, Kafka, Kinesis and Event Hubs; decoding, hop events, shapes, schema checks, dead letters, aggregates, counters and its own health |
| `cmd/journey/` | The journey service and its page: verdicts, fleet, mappings, alerts, silences, watch mode, sign-in and the HTTP API |
| `cmd/ingest/` | Turns spans from services that already trace into hop events |
| `cmd/journeyprobe/` | A small prototype that compares two hops in memory, kept as the simplest example of a journey |
| `deploy/` | Hopwake's own stack: tap, OpenTelemetry Collector, ClickHouse, journey service |
| `deploy/azure/` | An example deployment on Azure, started when in use: Bicep, the VM's stacks and `scripts/azure-live.sh` (its README) |
| `reference/` | A self-contained IoT pipeline with a simulated fleet, used to develop and test Hopwake |
| `reference/qa/` | A broker and cluster locked down like a production one, to check the tap needs only read rights and to measure it (`scripts/qa-tap.sh`, also with Protobuf: `--protobuf reference/qa/protobuf`, and over mutual TLS: `--mtls`) |
| `reference/azure/` | A pipeline shaped like Azure IoT Hub routing to Event Hubs: devices on IoT Hub's MQTT topics, a route (`reference/hubroute`) onto the Event Hubs emulator with IoT Hub's system properties, and a Function-like consumer (`reference/ehstore`) that marks what it stores. `scripts/cloud-azure.sh` runs it once on real Azure |
| `reference/aws/` | A pipeline shaped like AWS IoT Core: devices over MQTT, an IoT Core rule (`reference/iotrule`) onto a Kinesis stream (kinesis-mock), and a Lambda-like consumer (`reference/kinstore`) that marks what it stores. `scripts/cloud-aws.sh` runs it once on real AWS |
| `reference/sparkplug/` | A Sparkplug B pipeline: edge nodes (`reference/sparksim`) with births, aliases and a rebirth, and a host application (`reference/sparkhost`) that writes device data to Kafka |
| `reference/latest`, `readingsapi`, `dashboard`, `viewers`, `kafkastore` | What the Schema Registry, Sparkplug B, AWS and Azure scenarios do past their store: each device's latest reading in Postgres, a readings API and a dashboard that mark what they serve with the Go hook, viewers that keep dashboards open, and the Sparkplug scenario's store |
| `reference/mqtt-kafka/` | A fleet of devices and the services behind them: Protobuf over MQTT 5, routing by message type, and services in Java, Python, Rust, .NET and Node, each with its own hook; a reading switches from the device's serial to an asset ID on the way, and meters report through their device |
| `reference/registry/` | A pipeline whose readings go through a Confluent Schema Registry, in Avro and Protobuf; `scripts/check-scenario.sh` runs the shared checks every scenario must pass |
| `reference/profiles/` | Device kinds as configuration: channels, cadence, and devices behind a gateway (`docs/rules.md`, "Device kinds") |

