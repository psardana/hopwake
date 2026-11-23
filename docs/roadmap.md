# Features and status

What Hopwake does today, what it has been tried on, and what comes next.

## Today

| Feature | What you get | Read more |
| --- | --- | --- |
| **Follow every reading** | Each reading followed across every hop by a journey ID each hop works out on its own; across a device's change of name, learned from a hook or from a message that carries both names; through gateways; past restarts | [How it works](architecture.md) |
| **Read-only taps** | MQTT 3.1.1 and 5, Sparkplug B, LoRaWAN gateways and network servers (ChirpStack), Kafka (with a Confluent Schema Registry) and its consumer groups, such as Kafka Connect sinks and Flink jobs, RabbitMQ, NATS and JetStream, Google Cloud Pub/Sub, OPC UA servers (signed and encrypted, or not), stores that take readings by themselves (Postgres, SQL Server, Azure Data Explorer), Amazon Kinesis, Azure Event Hubs and IoT Hub's built-in endpoint; JSON, Protobuf and Avro; mutual TLS; its own health | [Tap](tap.md), [Managed clouds](clouds.md) |
| **Hooks** | Go, Java with a Spring Boot starter, Python, .NET, Rust, Node; C for devices; services' own OpenTelemetry spans; ingest services, such as HTTP and CoAP endpoints, mark what they took in and what they refused, with why | [Hooks](hooks.md) |
| **Verdicts** | Per device and channel: ok, stopped at a named hop with the reason, held at a hop that keeps readings (and late or lost once they go on), silent, never seen; device kinds and expected cadence; aggregates judged against what their devices sent; groups such as plants, from the readings or the fleet file, with one verdict when a group fails together | [Rules file](rules.md) |
| **Mappings** | While you watch a device, how each service changes the fields, proposed from its payloads; a confirmed mapping becomes a check | [Rules file](rules.md#route) |
| **Alerts** | Webhook, Slack, Teams, e-mail; one message per cause, after a grace period; blind taps; wrong values; silences and maintenance windows | [Alerts](alerts.md) |
| **Sign-in and access** | Any OpenID Connect provider; roles per project, for people, groups and tokens; several projects in one installation | [Sign-in and access](access.md) |
| **Install** | Docker Compose from published images, or a Helm chart for Kubernetes; a new project's page walks you to its first reading | [Bundle](../deploy/bundle/README.md), [Chart](../deploy/helm/hopwake/) |

## Tried on

Seventeen reference pipelines, each with a guide captured from a real run: MQTT and Kafka with services in five languages, plant telemetry, a Schema Registry, Sparkplug B, LoRaWAN, edge gateways that store and forward, Kafka Connect and Flink sinks, RabbitMQ, NATS and JetStream, Google Cloud Pub/Sub on Google's emulator and on a real project, Pub/Sub, Dataflow and BigQuery, HTTP and CoAP ingest, plants of sensors that fail as a whole, stores that take readings by themselves (Postgres, and Azure Data Explorer on Microsoft's emulator and on a real cluster fed by its own Event Hubs data connection), controllers over OPC UA, signed and encrypted, and real AWS IoT Core and Azure IoT Hub. Hopwake has not yet watched a production fleet; if you try it on yours, we would like to hear how it went.

Measured: one tap reads 20,000 Protobuf readings a second on each side, MQTT and Kafka, with nothing missed, on about 1.8 cores. Following a sink's consumer group as well, one tap keeps up at 20,000 readings a second on each side, with nothing missed and at most 37 ms behind, on about 1.4 cores and 550 MiB (`scripts/qa-tap.sh --sinks`, a 10-core machine). With 1.5 million sensors reporting every five minutes, a round of verdicts takes 1.7 s in 588 MiB on a laptop; with 10 million, 10 to 15 s on 8 cores ([Sizing](sizing.md)).

## Next

| Feature | What it adds |
| --- | --- |
| **Your pipeline** | Hopwake has followed reference pipelines and real cloud services, not yet a production fleet. What the first teams find on theirs decides what comes next |
