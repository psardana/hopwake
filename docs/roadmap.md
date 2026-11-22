# Features and status

What Hopwake does today, what it has been tried on, and what comes next.

## Today

| Feature | What you get | Read more |
| --- | --- | --- |
| **Follow every reading** | Each reading followed across every hop by a journey ID each hop works out on its own; across a device's change of name; through gateways; past restarts | [How it works](architecture.md) |
| **Read-only taps** | MQTT 3.1.1 and 5, Sparkplug B, Kafka (with a Confluent Schema Registry), Amazon Kinesis, Azure Event Hubs and IoT Hub's built-in endpoint; JSON, Protobuf and Avro; mutual TLS; its own health | [Tap](tap.md), [Managed clouds](clouds.md) |
| **Hooks** | Go, Java with a Spring Boot starter, Python, .NET, Rust, Node; C for devices; services' own OpenTelemetry spans | [Hooks](hooks.md) |
| **Verdicts** | Per device and channel: ok, stopped at a named hop with the reason, silent, never seen; device kinds and expected cadence; aggregates judged against what their devices sent | [Rules file](rules.md) |
| **Mappings** | While you watch a device, how each service changes the fields, proposed from its payloads; a confirmed mapping becomes a check | [Rules file](rules.md#route) |
| **Alerts** | Webhook, Slack, Teams, e-mail; one message per cause, after a grace period; blind taps; wrong values; silences and maintenance windows | [Alerts](alerts.md) |
| **Sign-in and access** | Any OpenID Connect provider; roles per project, for people, groups and tokens; several projects in one installation | [Sign-in and access](access.md) |
| **Install** | Docker Compose from published images, or a Helm chart for Kubernetes | [Bundle](../deploy/bundle/README.md), [Chart](../deploy/helm/hopwake/) |

## Tried on

Six reference pipelines, each with a guide captured from a real run: MQTT and Kafka with services in five languages, plant telemetry, a Schema Registry, Sparkplug B, and real AWS IoT Core and Azure IoT Hub. Hopwake has not yet watched a production fleet; if you try it on yours, we would like to hear how it went.

Measured: one tap reads 20,000 Protobuf readings a second on each side, MQTT and Kafka, with nothing missed, on about 1.8 cores.

## Next

| Feature | What it adds |
| --- | --- |
| **LoRaWAN** | Readings through gateways and a network server (ChirpStack), including the same reading heard by several gateways |
| **Edge store-and-forward** | Gateways that buffer while offline and send hours late: late readings told apart from lost ones |
| **Connector sinks** | Readings written by Kafka Connect and Flink to databases and object storage, where no hook fits |
| **A first-run walkthrough in the page** | A new project with no data yet walks you to its first journey |

Later: RabbitMQ and NATS taps, Google Cloud Pub/Sub, OPC UA gateways, HTTP and CoAP ingest.
