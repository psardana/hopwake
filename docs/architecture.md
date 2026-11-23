# How Hopwake works

Hopwake sits beside an IoT pipeline and changes nothing in it. A read-only tap reads the brokers and streams, and a few lines of hook code mark the hops no tap can see. Each sighting of a reading becomes a small hop event. The journey service puts each reading's hop events together and says, per device, where its readings stop and why.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/architecture-dark.svg">
  <img alt="Hopwake's parts: a read-only tap reads brokers and streams, and hooks in services and devices mark the hops no tap can see; both send hop events through an OpenTelemetry Collector into ClickHouse. The journey service reads them with the rules, fleet and access files, and serves people on its page, the team through alerts, and other tools through its API. The tap and hooks ask it what to watch, what to capture and redact, and which aliases a device has." src="img/architecture-light.svg" width="900">
</picture>

## The parts

| Part | What it does | Read more |
| --- | --- | --- |
| **Tap** | Subscribes to MQTT topics, Kafka topics, RabbitMQ exchanges (through a queue of its own), NATS subjects and JetStream streams (through a consumer of its own), Pub/Sub topics (through a subscription of its own), Kinesis streams and Event Hubs with read-only rights, beside the pipeline's own readers, and follows sinks such as Kafka Connect and Flink by their consumer groups' committed offsets. Decodes JSON, Protobuf, Avro, Sparkplug B and LoRaWAN frame headers, works out each reading's journey ID, and reports its own health, so a gap in its view is never taken for a loss. | [tap.md](tap.md) |
| **Hooks** | A few lines in a service, in Go, Java (with a Spring Boot starter), Python, .NET, Rust or Node, or in a device's firmware in C. They mark a reading received, passed on, stored or served, or refused with why, and send its payload while someone watches the device. An ingest service that devices post to over HTTP or CoAP marks its pipeline's first hop this way. They never block or fail the service. | [hooks.md](hooks.md) |
| **Collector** | A standard OpenTelemetry Collector. One receiver per project; every tap and hook sends with a token, and the collector stamps the project the token belongs to. | [access.md](access.md) |
| **ClickHouse** | Keeps hop events ordered by project, device and time, so one device's history is one lookup. Also counters, tap health, payload samples, alerts and silences. | [hop-event.md](hop-event.md) |
| **Journey service** | Judges every device against the route in the rules file, proposes how services map fields, and sends alerts. Serves the page and the HTTP API, with sign-in through your OpenID Connect provider and roles per project. | [rules.md](rules.md), [alerts.md](alerts.md), [api.md](api.md) |

## Following one reading

Every hop works out the same **journey ID** on its own, from the project, the device and the reading's sequence number, or its message type and time when it has none. Nothing is added to your messages, so this works over MQTT 3.1.1, which has no headers. Where a pipeline carries a W3C `traceparent`, Hopwake can use it instead.

- **A device that changes its name on the way**, a serial that becomes an asset ID, is followed through an alias pair that a hook teaches once, or that the tap learns from a message carrying both names.
- **A device that counts again after a restart** repeats its IDs. A boot counter in the reading keeps them apart; without one, readings far apart in time are told apart.
- **Devices behind a gateway** are judged on their own, through their gateway.

## Judging a device

The rules file declares the **route** a reading should take, per message type. For each device and channel the journey service compares the hops its readings reached with that route:

| Verdict | Means |
| --- | --- |
| ok | Readings reach every hop of the route |
| stopped | Readings stop at a named hop: lost, refused with a reason, unreadable because they break the schema, or arriving in a form the rules cannot number, such as a value a gateway now forwards in another encoding |
| held | Readings wait at a hop that keeps them, such as an edge gateway that stores and forwards, for no longer than the route allows |
| silent | Nothing from the device on that channel for longer than its kind allows |
| unknown | A device the fleet list expects has never been seen |

Hops that happen only on demand, such as a reading served to someone who asks, are shown when they happen and never count as a stop. Readings that waited at a hop that keeps them and then went on are told as late, and those it dropped as lost, even while the device's newest readings are fine. While a tap is not fully watching a hop, verdicts there wait for it rather than blame the pipeline.

## What it keeps

| Data | Kept |
| --- | --- |
| Hop events and counters | 30 days by default (`HOPWAKE_RETENTION`) |
| Raw spans they are made from | 1 day by default (`HOPWAKE_RAW_RETENTION`) |
| Payload samples, only for watched devices, redacted | 24 hours |
| Alerts sent | 30 days |

## Principles

1. **Beside the pipeline, fail open.** A tap reads like any other reader; a hook that cannot send drops its marks. Hopwake being down never slows the pipeline.
2. **IDs worked out, not carried.** Every hop derives the journey ID from what the reading already holds.
3. **Device first.** The store is ordered by device, because the question is always about one device.
4. **Sample readings, count everything.** A tap can send one reading in N, chosen by journey ID so a sampled reading is complete at every hop. Counters cover all traffic, and watched devices, rejections and schema breaks are always sent.
5. **Payloads only when asked.** Hopwake keeps payloads only while someone watches a device, redacts the fields you name at the tap and the hook, and keeps them for a day.
6. **Standard parts.** OTLP on the wire, the OpenTelemetry Collector for ingest, ClickHouse for storage.

## Scale

One tap reads 20,000 Protobuf readings a second on each side, MQTT and Kafka, with nothing missed, on about 1.8 cores (measured with `scripts/qa-tap.sh` against a broker and cluster locked down like production). More taps share a load by topic or partition.
