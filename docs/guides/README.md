# Guides

Each guide runs one scenario on your machine and follows **one real reading** through every hop of its pipeline: the payload there, the rule or hook that sees it, and how Hopwake ties every hop to the same reading. Then it breaks the pipeline on purpose and shows what Hopwake says.

The values, verdicts, alerts and screenshots in each guide come from a real run (`scripts/guide-capture.sh <scenario>`), and CI checks every guide still matches them.

| Guide | The pipeline | What it shows best | Time |
| --- | --- | --- | --- |
| [Plant telemetry](plant.md) | JSON over MQTT 3.1.1, a bridge, Kafka, a normaliser, an aggregator, Postgres, an API and a portal | Journey IDs from sequence numbers, a service's own spans as a hop, one aggregate standing for many readings, a wrong conversion caught by a confirmed mapping | 20 min |
| [MQTT and Kafka](mqtt-kafka.md) | Protobuf over MQTT 5, a routing bridge, Kafka, services in Java, Python, Rust, .NET and Node | Hooks in five languages, a device that changes its name halfway, alerts, mappings across services | 30 min |
| [Schema Registry](registry.md) | Avro and Protobuf with a Confluent Schema Registry, then a store, a readings API and a dashboard | Decoding by registry ID, a refusal with its reason, a record the registry cannot name, a shape change tied to its schema version | 15 min |
| [Sparkplug B](sparkplug.md) | Sparkplug B births and data over MQTT, a host writing Kafka, a store, a readings API and a dashboard | Metrics named from births, a host that drops one device, data no birth can name after a rebirth | 15 min |
| [LoRaWAN](lorawan.md) | Sensors heard by several gateways, a ChirpStack network server, an application, a readings API and a dashboard | A sensor known by its network address at the gateways and by DevEUI after, one frame heard by several gateways, a frame the network server refuses | 15 min |
| [Edge store-and-forward](edge.md) | Edge gateways that keep readings while they cannot send, a central broker, a store, a readings API and a dashboard | Gateways that say what they did with each reading; readings held at a gateway, then late, apart from readings it dropped | 15 min |
| [Kafka Connect and Flink sinks](sinks.md) | Kafka, Kafka Connect's JDBC sink to Postgres and S3 sink to object storage, a Flink SQL job | Sinks followed by their consumer groups, one channel per sink, a reading two sinks refuse with Connect's own reason | 15 min |
| [RabbitMQ](rabbitmq.md) | RabbitMQ topic exchanges, an ingest worker, a store, a readings API and a dashboard | The tap's own queue and the few rights it takes, a binding that picks messages, a refusal exchange with a reason header | 15 min |
| [AWS IoT Core](aws.md) | IoT Core rules into Kinesis, a function, a readings API and a dashboard, run on real AWS | A tap with a read-only certificate and role, a rule whose SQL drops a device, a function that drops another | 30 min, a few cents |
| [Azure IoT Hub](azure.md) | IoT Hub's built-in endpoint and a route into Event Hubs, a function, a readings API and a dashboard, run on real Azure | A tap reading the built-in endpoint with a read-only policy, devices told apart by the hub's own identity, a route that drops a device, a function that drops another | 30 min, about a dollar |

Coming next ([features and status](../roadmap.md)): NATS, Google Cloud Pub/Sub, OPC UA gateways, and HTTP and CoAP ingest, each with a guide of its own.

New to Hopwake? The [walkthrough](../walkthrough.md) takes you from a first look to your own pipeline. Of the guides, start with **MQTT and Kafka**: it covers the most.

## What every guide has

1. **The pipeline**, drawn, and where Hopwake watches it.
2. **Start it**: the commands, and what you should see.
3. **Follow one reading**: hop by hop, the payload, the rule, the journey ID worked out from the values.
4. **How each service changes the fields**: the mapping Hopwake proposed from paired readings.
5. **Break it**: each planted fault and Hopwake's sentence about it, and the alerts a team received.
6. **Make it yours**: what to change for your own pipeline.

## Keeping a guide true

```bash
scripts/guide-capture.sh mqtt-kafka    # run it, capture, screenshot, render (about 12 minutes)
go run ./cmd/guidedoc check                # what CI runs: does every guide match its captured values?
```

Prose is written by hand. The blocks between `<!-- guide:… -->` and `<!-- /guide -->` are filled by `cmd/guidedoc`; edit the prose around them, not inside them.
