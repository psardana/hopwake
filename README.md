# Hopwake

**Distributed tracing for every device's data: see where a reading stopped, and why.**

[![CI](https://github.com/psardana/hopwake/actions/workflows/ci.yml/badge.svg)](https://github.com/psardana/hopwake/actions/workflows/ci.yml)
[![Go](https://img.shields.io/github/go-mod/go-version/psardana/hopwake)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

[Walkthrough](docs/walkthrough.md) · [Guides](docs/guides/README.md) · [How it works](docs/architecture.md) · [Rules file](docs/rules.md) · [Hooks](docs/hooks.md) · [Contributing](CONTRIBUTING.md)

A reading leaves a device, crosses a broker or a cloud's IoT ingest, a stream such as Kafka, Kinesis or Event Hubs, and a few services that reshape, store and serve it, and finally reaches an app or a dashboard. When it does not arrive, finding where it stopped means reading broker logs, consumer offsets and service logs one at a time.

Hopwake sits beside that pipeline and follows **each device's readings across every hop**. It tells you, per device, *readings reach every hop, 1.2s from first to last*, or *readings stop at the measurements service: they could not be read, a required field is missing*.

- **Beside the pipeline, never in it.** A tap reads brokers and streams (MQTT, Kafka, Kinesis, Event Hubs) with read-only rights. Nothing in the data path changes, and nothing slows down if Hopwake is down.
- **Every hop, inside services too.** Small hooks in Go, Java (with a Spring Boot starter), Python, .NET, Rust and Node mark the hops no tap can see: a row stored, a response served. Devices can mark their own sends with a C hook.
- **No IDs to propagate.** MQTT 3.1.1 has no headers, so each hop works out the same journey ID on its own from the device and its sequence number or time, even after the device's name changes on the way.
- **Where and why.** A verdict per device and channel: where readings stop, how many, and the reason when there is one: a schema break, a rejection, a device that went silent, a tap that was not looking.
- **Tells your team.** Alerts by webhook, Slack, Teams or e-mail, one message per cause, after a grace period.
- **Shows how services change the data.** While you watch a device, every hop sends what it holds of a reading, redacted, and Hopwake proposes how each service maps the fields: `battery_charge_wh = battery_charge_kwh * 1000`.

## Works with

| | Today | Next ([features and status](docs/roadmap.md)) |
| --- | --- | --- |
| **Devices** | MQTT 3.1.1 and 5, Sparkplug B edge nodes, LoRaWAN sensors through gateways and a network server (ChirpStack), devices behind a gateway, edge gateways that store and forward, devices that mark their own sends (C hook) | OPC UA gateways |
| **Brokers and ingest** | Any MQTT broker, AWS IoT Core, Azure IoT Hub | HTTP and CoAP ingest |
| **Streams** | Kafka, with or without a Confluent Schema Registry; Amazon Kinesis; Azure Event Hubs | RabbitMQ, NATS, Google Cloud Pub/Sub |
| **Payloads** | JSON, Protobuf, Avro, Sparkplug B | |
| **Services** | Hooks in Go, Java (with a Spring Boot starter), Python, .NET, Rust and Node; services' own OpenTelemetry spans; sinks with no place for a hook, such as Kafka Connect and Flink, by their consumer groups | |
| **Runs on** | Docker Compose, Kubernetes (Helm), Azure; tried on real AWS and Azure pipelines | |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/guides/img/mqtt-kafka-stopped-dark.png">
  <img alt="A device page in Hopwake: a device's readings cannot be read at the measurements topic, drawn hop by hop from the device to the reports API, with the reason and what changed in the payload" src="docs/guides/img/mqtt-kafka-stopped-light.png" width="900">
</picture>

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/how-it-works-dark.svg">
  <img alt="Hopwake sits beside a pipeline of devices, a broker or IoT ingest, a bridge or rule, a stream, services and apps, and changes none of it. A read-only tap reads the broker and the stream; hooks mark hops inside services and on devices. Both send hop events through an OpenTelemetry Collector into ClickHouse, and the journey service says per device where readings stop and why, on its page, through its API and as alerts." src="docs/img/how-it-works-light.svg" width="900">
</picture>

Each time a tap or a hook sees a reading, it sends a small **hop event**: a standard OpenTelemetry span whose trace ID is the reading's journey ID. ClickHouse keeps them ordered by device and time, so one device's history is one lookup. The journey service compares what each device's readings reached with the **route** you declared in a [rules file](docs/rules.md), and says what it finds. More in [How it works](docs/architecture.md).

## Quickstart

You need Docker with Compose and about 6 GB of free memory. From the repository's root, start a fleet of 50 devices that report over MQTT, and the Kafka services behind them:

```bash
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

Open <http://localhost:8090> and sign in as `owner@hopwake.test`, password `hopwake-owner` (a test user of the local sign-in provider). Within three minutes the fleet page shows seven devices that need attention, each with where its readings stop and why.

Or ask the API:

```bash
curl -s -H 'Authorization: Bearer hopwake-dev-checks' http://localhost:8090/api/devices/SN00000043 | jq -r .verdict.sentence
```

<!-- guide:sentence scenario=mqtt-kafka device=SN00000043 -->
```
SN00000043: readings stop at measurements-service. 46 readings since 04:16:18 UTC reached kafka:device.measurements and never arrived at hook:measurements-service.received. They could not be read at kafka:device.measurements: decode Measurement: required field counters not set.
```
<!-- /guide -->

This runs the MQTT and Kafka scenario, the one with the most hops; the [MQTT and Kafka guide](docs/guides/mqtt-kafka.md) follows one reading through all ten from here. The other scenarios each have a guide of their own, below.

## Guides

Pick the guide closest to your pipeline. Each runs a scenario on your machine, or on a real cloud, and follows one real reading through every hop, with the values captured from a real run.

| Guide | The pipeline | Runs on |
| --- | --- | --- |
| [MQTT and Kafka](docs/guides/mqtt-kafka.md) | Protobuf over MQTT 5, a routing bridge, Kafka, services in Java, Python, Rust, .NET and Node | your machine |
| [Plant telemetry](docs/guides/plant.md) | JSON over MQTT 3.1.1, Kafka, a normaliser, an aggregator, Postgres, an API and a portal | your machine |
| [Schema Registry](docs/guides/registry.md) | Avro and Protobuf with a Confluent Schema Registry, a store, a readings API and a dashboard | your machine |
| [Sparkplug B](docs/guides/sparkplug.md) | Sparkplug B births and data over MQTT, a host writing Kafka, a store, a readings API and a dashboard | your machine |
| [LoRaWAN](docs/guides/lorawan.md) | Sensors heard by several gateways, ChirpStack, an application, a readings API and a dashboard | your machine |
| [Edge store-and-forward](docs/guides/edge.md) | Gateways that keep readings while they cannot send, a central broker, a store, a readings API and a dashboard | your machine |
| [Kafka Connect and Flink sinks](docs/guides/sinks.md) | Kafka, Kafka Connect's JDBC and S3 sinks, a Flink job | your machine |
| [AWS IoT Core](docs/guides/aws.md) | IoT Core, a rule into Kinesis, a function, a readings API and a dashboard | real AWS, a few cents |
| [Azure IoT Hub](docs/guides/azure.md) | IoT Hub's built-in endpoint, a route into Event Hubs, a function, a readings API and a dashboard | real Azure, about a dollar |

Coming next ([features and status](docs/roadmap.md)): RabbitMQ and NATS, Google Cloud Pub/Sub, OPC UA gateways, and HTTP and CoAP ingest, each with a guide of its own.

## Documentation

| | |
| --- | --- |
| **Learn** | [Walkthrough](docs/walkthrough.md): from first look to your own pipeline · [Guides](docs/guides/README.md): one scenario each, hop by hop |
| **Do** | [Install it](deploy/bundle/README.md) · [Describe a pipeline](docs/rules.md) · [Run a tap](docs/tap.md) · [Add a hook](docs/hooks.md) · [Set up alerts](docs/alerts.md) · [Sign-in and access](docs/access.md) · [Managed clouds](docs/clouds.md) |
| **Look up** | [Rules file](docs/rules.md) · [Hook contract](docs/hooks.md) · [Hop events](docs/hop-event.md) · [HTTP API](docs/api.md) |
| **Understand** | [How it works](docs/architecture.md) · [Compared with plain OpenTelemetry](docs/baseline-opentelemetry.md) · [Features and status](docs/roadmap.md) |

## Status

Hopwake has been tried on six reference pipelines, two of them on real AWS and Azure, and has not yet watched a production fleet: if you try it on yours, we would like to hear how it went. [Features and status](docs/roadmap.md) lists what it does today and what comes next.

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to run every check locally (`scripts/ci.sh`), where things are in the code, and how changes are reviewed. Please report security problems privately, as [SECURITY.md](SECURITY.md) describes.

## License

Apache License 2.0. See [LICENSE](LICENSE).
