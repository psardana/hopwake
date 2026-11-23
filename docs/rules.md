# The rules file

One YAML file tells Hopwake how to follow readings through a pipeline: where each hop finds the device and sequence number, the route readings should take, and what is known about their payloads. Taps, the journey service and ingest all read the same file. The reference pipeline's is [`reference/journey-rules.yaml`](../reference/journey-rules.yaml).

## Tenant

```yaml
tenant: reference
```

Part of every journey ID, so two tenants' devices never share one.

## Sources

Each source is something a tap reads, or a hop a service marks itself. A source's hop name is its kind, a colon and its match, e.g. `kafka:telemetry.raw`.

| Field | Meaning |
| --- | --- |
| `name` | For people |
| `kind` | `mqtt`, `kafka`, `kinesis`, `eventhub`, `rabbitmq`, `nats`, `jetstream`, `pubsub`, `store`, `opcua`, `hook`, `device` or `group` |
| `match` | MQTT topic filter (`+`, `#`), Kafka topic, Kinesis stream name, RabbitMQ exchange, NATS subject (`*`, `>`), JetStream stream name, Pub/Sub topic ID, a hook's or device hop's name, or a consumer group's ID |
| `topic` | Device sources: the MQTT topic filter the device marks arrive on. Group sources: the Kafka topic the group reads |
| `device_from_topic` | MQTT and device sources: the topic with `{device}` in place of the device level |
| `device_field` | Field holding the device (a dotted path such as `meta.serial` works) |
| `device_header` | Kafka header or MQTT user property holding the device |
| `device_from_key` | Kafka and Kinesis: the record key, or the partition key, is the device |
| `device_alias` | The device found above is an alias of this kind (for example `assetId`), not the device itself; see below |
| `seq_field` | Field holding the device's sequence number |
| `seq_from` | Header or user property holding the sequence number |
| `boot_field`, `boot_from` | Optional boot counter or boot ID, from a field or a header, so a reboot does not reuse journey IDs |
| `time_field` | No sequence number: the field holding the reading's own time; a comma-separated list is tried in order |
| `format` | `json` (default), `protobuf`, `sparkplug` or `lorawan` (see below), or `registry`: records in a schema registry's wire format (a zero byte and the schema's ID before the payload), Avro, Protobuf or JSON Schema |
| `registry` | Registry only: `url`, and `user` and `password_env` (the environment variable holding the password) for a registry that needs them. The tap reads each schema once, by ID, with read-only access; the record's type is the Avro record's or Protobuf message's full name |
| `type_from` | JSON only: the Kafka header or MQTT 5 user property naming each message's type, for routes by type. Without it a reading's type is empty, and a hook marking the same reading passes an empty type, so both work out one journey ID |
| `proto` | Protobuf only: `path` (a directory of `.proto` files, relative to the rules file) and either `type_from` (the header or user property naming each message's type) or `type` (one fixed type) |
| `as_type` | The message type to count readings as, where this hop no longer carries the original one |
| `device_alias` | The device found above is an alias of this kind, such as `assetId`; see [Readings that change identity](#readings-that-change-identity) |
| `teach_alias` | `kind` and `field`: a field of each reading holds another ID the device goes by, and the tap learns the pair; see [Readings that change identity](#readings-that-change-identity) |
| `schema` | Optional JSON Schema file the payloads are declared to follow, relative to the rules file |
| `validate_every` | Check one reading in N against the schema (default 1) |
| `role` | Empty, `dead-letter` or `aggregate` |
| `rejects` | Dead letters: the route hop their readings never reached |
| `reason_header` | Dead letters: the Kafka header that says why |
| `window_header` | Aggregates: the Kafka header carrying the window record |

Set exactly one of `device_from_topic`, `device_field`, `device_header` and `device_from_key`, and exactly one of `seq_field`, `seq_from` and `time_field`. Hook sources take only `name`, `kind` and `match`; the service passes the device and sequence number itself. Device sources take `name`, `kind`, `match`, `topic` and `device_from_topic`; see [Device marks](#device-marks). Group sources take `name`, `kind`, `match` and `topic`; see [Consumer groups](#consumer-groups). Aggregate sources take no device, sequence or schema fields.

A payload that breaks its declared schema becomes a hop event with `op: error` and a short reason, such as `pressure_kpa: got string, want number`. The reading still counts as having reached the hop.

A message whose device is known but whose sequence number, time or boot field holds something else, such as `{"Type": 7, "Body": 135}` where a number was, cannot be numbered, so it cannot be tied to the same reading at other hops. The tap records it beside the hop (at `<hop>#unnumbered`, `op: error`) with why, such as `"value" holds an object, not a sequence number`; it never counts as having reached the hop, and the verdict says the readings arrive there but cannot be numbered. A message without the field at all is taken for another kind of message and skipped.

## Protobuf sources

```yaml
- name: devices
  kind: mqtt
  match: fleet/+/up/#
  device_from_topic: fleet/{device}/up/#
  format: protobuf
  proto: {path: protos, type_from: MessageType}
  time_field: measurement_time
```

The tap compiles the directory once and decodes each payload as the type its header or user property names. The decoded message is handed on as JSON, with the proto field names, so shapes, schema checks, watch mode, redaction and mappings work as for JSON. Shapes take their types from the descriptor. A payload that does not decode, a missing required field or an unknown type becomes an `op: error` hop event with a short reason, and the same bad message is joined across hops by a hash of its bytes.

## Sparkplug B sources

Sparkplug B (an Eclipse specification for industrial MQTT) defines both the topics and the payload, so a `format: sparkplug` source takes no device, sequence or time fields:

```yaml
  - name: edge nodes, in the Sparkplug namespace
    kind: mqtt
    match: spBv1.0/plant/#
    format: sparkplug
```

- The device is the edge node (`group/edge`) or the device behind it (`group/edge/device`), from the topic; the message type is `sparkplug.` and the Sparkplug type: `sparkplug.DDATA`, `sparkplug.DBIRTH`, and so on. Routes pick them by type as usual.
- Readings are numbered by the payload's timestamp (milliseconds); set `time_precision: 1ms` and have later hops carry the same time.
- Births name each metric and may give it a numeric alias; later data messages may carry the alias alone. The tap keeps the births it sees per edge node, names the metrics of data messages from them, and decodes each payload to JSON (`{"timestamp":…, "seq":…, "metrics":{"flow_lpm":41.2,…}}`), so shapes and mapping proposals work as for any JSON. A new NBIRTH starts a new session and forgets the old aliases.
- A data message whose aliases no birth defined (the tap started after the birth, or a device was not born again after a rebirth) is an error with that reason, as a schema break. Device IDs hold slashes; the journey view and its API take them URL-encoded.
- `reference/sparkplug` is a pipeline of edge nodes and a host application that writes device data to Kafka; `scripts/check-scenario.sh reference/sparkplug/checks.env` runs the shared checks on it.

## LoRaWAN sources

A LoRaWAN sensor's reading crosses the radio to one or more gateways, a network server that checks and decrypts it, and an application. With ChirpStack, both ends are MQTT topics a tap can read: the gateway bridge's uplinks and the network server's integration.

```yaml
  - name: uplinks the gateways forwarded
    kind: mqtt
    match: eu868/gateway/+/event/up
    format: lorawan
    device_field: devAddr
    device_alias: devAddr
    seq_field: fCnt
  - name: uplinks the network server decoded
    kind: mqtt
    match: application/+/device/+/event/up
    device_field: deviceInfo.devEui
    seq_field: fCnt
    teach_alias: {kind: devAddr, field: devAddr}
```

- `format: lorawan` reads the gateway bridge's JSON events. The frame's payload is encrypted, so the tap reads only its header: the sensor's network address (`devAddr`), the frame counter (`fCnt`), the port and frame type, and the gateway, signal strength and frequency. Join requests and other frames that carry no reading are skipped.
- A gateway frame names the sensor only by its network address. The network server's event names it by DevEUI and network address both, so `teach_alias` there teaches the tap each pair, and the gateway frames land on the sensor's journey. No hook is needed for this.
- The same frame heard by several gateways is one reading: each copy is a sighting of the same journey at the gateway hop.
- A sensor whose frames reach the gateways but never the network server's topic stopped at the network server, for example over a wrong session key or a frame counter it refused. ChirpStack says why in its own logs.
- `reference/lorawan` runs ChirpStack with simulated gateways and sensors; [the LoRaWAN guide](guides/lorawan.md) follows one reading through it.

## Consumer groups

Where no hook fits, such as a Kafka Connect sink or a Flink job, a sink can still be a hop: it is a consumer group, and it commits how far it got. A `group` source names the group and the topic it reads:

```yaml
  - name: the JDBC sink to Postgres
    kind: group
    match: connect-jdbc-sink      # the group's ID; Connect names a sink's group connect-<connector>
    topic: readings               # a topic the tap reads as a kafka source
```

- The hop is `group:connect-jdbc-sink`. A reading reaches it when the group's committed offset passes the record the reading came in. The tap keeps the records it read for a while, by partition and offset, and asks Kafka for each group's committed offsets every two seconds. It needs describe rights on the group, nothing more.
- A sink commits after it wrote, so a reading reaches the hop a little after it was stored: at Connect's offset flush (`offset.flush.interval.ms`) or at a Flink checkpoint. Keep that under the grace (15 s), or the wait counts against the sink. A Flink job commits to Kafka only with checkpointing on.
- The first offsets the tap sees only set where it starts; what a group did before the tap read along is not known.
- A sink that sends what it cannot take to a dead-letter topic moves its offset past it all the same. Add the dead-letter topic as a `dead-letter` source that `rejects: group:<id>`: a reading it names does not count as having reached the sink, and its reason is the dead letter's. Kafka Connect puts the error in `__connect.errors.exception.message` with `errors.deadletterqueue.context.headers.enable`.
- Sinks that read the same topic side by side belong on routes of their own, one channel per sink, so one that stops is not hidden behind the others.
- A commit says the sink is done with a record, not that the row exists. Where that matters, `verify` checks the sink's store, Postgres for now, before Hopwake believes the commit:

  ```yaml
    verify:
      postgres_env: HOPWAKE_VERIFY_POSTGRES   # the variable holding a read-only connection string
      query: SELECT 1 FROM readings WHERE device = $1 AND seq = $2
  ```

  The query gets the device (`$1`) and the sequence number (`$2`) and returns a row when the reading is there. The tap asks up to three times, five seconds apart; a reading still missing is refused at the sink with *committed, but the store has no row for it*, recorded at the hop `group:<id>#unwritten`, beside the group's hop the way a dead-letter topic is. A store the tap cannot ask is not held against the sink: the commit is believed, and the tap logs it once.
- `reference/sinks` runs Kafka Connect's JDBC and S3 sinks and a Flink job; [the sinks guide](guides/sinks.md) follows one reading into all three.

## RabbitMQ sources

RabbitMQ hands a message only to queues, so the tap reads an exchange through a queue of its own, bound with the source's `binding`:

```yaml
  - name: readings the gateway published
    kind: rabbitmq
    match: telemetry          # the exchange
    binding: plant.#          # the routing-key pattern; "#" (everything) if left out
    device_field: device
    seq_field: seq
```

- The tap's queue is exclusive to its connection, deleted when it goes, and named `hopwake.tap.<host>.<pid>.<n>`, so its user needs configure, write and read only on `^hopwake\.` and read on the exchanges it watches ([tap](tap.md)). The pipeline's own queues are never touched.
- `device_from_key` takes the device from the routing key; `device_header`, `seq_from` and a dead letter's `reason_header` read the message's headers.
- A queue that dead-letters to an exchange, or a service that refuses readings to one with the reason in a header, is followed as a `dead-letter` source on that exchange.
- `reference/rabbitmq` runs a RabbitMQ pipeline; [the RabbitMQ guide](guides/rabbitmq.md) follows one reading through it.

## NATS sources

The tap reads NATS two ways. A `nats` source is a core subject: the tap subscribes with no queue group, so it gets a copy of each message and takes none from the pipeline's subscribers or queue groups. A `jetstream` source is a stream: the tap reads what the stream **kept**, through a consumer of its own that acks nothing.

```yaml
  - name: readings the gateway published
    kind: nats
    match: telemetry.>                       # a subject; * is one token, > the rest
    device_from_topic: telemetry.*.{device}  # the device is a token of the subject
    seq_field: seq
  - name: readings the stream kept
    kind: jetstream
    match: READINGS                          # the stream's name
    subject: readings.>                      # optional: read only these of its subjects
    device_field: device
    seq_field: seq
```

- **Read subjects that JetStream publishers write to through their stream, not as `nats` sources.** A JetStream publish is a request that the stream answers. When no stream takes the subject, NATS answers at once that no one is there, unless some subscriber is: then the publisher waits for its timeout instead. A tap subscribed to that subject would turn a publisher's fast error into a slow one, and back up a worker that publishes one reading at a time. Subjects published to without waiting for an answer, such as devices' or gateways' telemetry, are safe to read as `nats` sources.
- A reading that no stream takes is lost at its publisher. A worker that marks what it published with a hook, `route` when the stream confirmed it and `drop` with the reason when it did not, tells Hopwake exactly that ([hooks](hooks.md)).
- The tap's consumer on a stream is named `hopwake-tap` (`TAP_NATS_NAME`), so its rights can be the consumer API for that one name ([tap](tap.md)). After a disconnect it carries on from the last message it read, as far as the stream still holds it; a core subscription cannot catch up on what was published while it was away.
- A work-queue stream lets only one consumer read a subject, so the tap cannot read it as a `jetstream` source.
- `device_from_topic` takes NATS subject patterns on `nats` and `jetstream` sources; `device_header`, `seq_from`, `traceparent_from` and a dead letter's `reason_header` read the message's NATS headers.
- `reference/nats` runs a NATS pipeline with a queue group and a JetStream stream; [the NATS guide](guides/nats.md) follows one reading through it.

## Pub/Sub sources

Google Cloud Pub/Sub hands each message to every subscription of its topic, so the tap reads a topic through a subscription of its own. It takes nothing from the pipeline's subscriptions, and since its subscription has no filter, it sees every message the topic got, including ones a pipeline subscription's filter leaves out.

```yaml
  - name: readings the gateway published
    kind: pubsub
    match: telemetry            # the topic's ID, in the project TAP_PUBSUB_PROJECT
    device_header: device       # a message attribute
    seq_field: seq
```

- Unless a source names one with `subscription`, the tap makes `hopwake-tap.<topic>` (`TAP_PUBSUB_NAME`), labelled `app=hopwake`. It keeps unacked messages for ten minutes, and Pub/Sub removes it a day after the tap last read it. It outlives a restart, so the tap carries on where it stopped, within those ten minutes.
- `subscription: projects/<project>/subscriptions/<id>` (or just the ID) reads through a subscription made for the tap, for teams that would rather not let the tap make its own. The tap then needs only to read it ([tap](tap.md)).
- `device_header`, `seq_from`, `traceparent_from` and a dead letter's `reason_header` read message attributes; `device_from_key` takes the device from the ordering key.
- A subscription's dead-letter topic is followed as a `dead-letter` source on that topic. Pub/Sub says nothing about why it gave up on a message, only how many times it tried and from which subscription, so without a `reason_header` the reason reads *Pub/Sub gave up after 5 deliveries to readings-store*.
- `reference/pubsub` runs a Pub/Sub pipeline on Google's emulator; [the Pub/Sub guide](guides/pubsub.md) follows one reading through it.

## Kinesis sources

Setting up a real AWS IoT Core pipeline, end to end: [docs/clouds.md](clouds.md).

A `kinesis` source reads an Amazon Kinesis data stream, for example the one an AWS IoT Core rule writes to. The tap reads every shard from the newest record on, never the stream's history, and needs only read rights: `kinesis:ListShards`, `kinesis:GetShardIterator` and `kinesis:GetRecords` on the stream. Start the tap with `-kinesis-region` (or `TAP_KINESIS_REGION`); credentials come the usual AWS way. `-kinesis-endpoint` points it at a local stand-in.

```yaml
  - name: the rule's Kinesis stream
    kind: kinesis
    match: telemetry
    device_from_key: true      # the partition key, which IoT Core rules usually set to the thing name
    seq_field: seq
```

- Kinesis records carry no headers, so the device comes from the partition key or a field, and the message type from a fixed `proto.type` or `as_type`.
- A shard that appears while the tap runs (a split or a merge) is read from its start. Each read waits a second, within Kinesis's five reads a second per shard; a throttled read waits longer.
- How long a record sat in the stream (its arrival time) is the delay the tap reports in its health.
- `reference/aws` is a pipeline shaped like IoT Core with a Kinesis rule action and a Lambda consumer, run locally; `scripts/check-scenario.sh reference/aws/checks.env` runs the shared checks on it.

An `eventhub` source reads one event hub over AMQP. Its main use is Azure IoT Hub's built-in endpoint (`messages/events`), which speaks AMQP only: reading it there needs no copy of the messages in an event hub of Hopwake's. `match` is the hop's name; the event hub itself is the one the connection string names (`EntityPath`), given in `TAP_EVENTHUB`, with the consumer group in `TAP_EVENTHUB_GROUP`. A rules file has at most one.

```yaml
  - name: what IoT Hub received, from its built-in endpoint
    kind: eventhub
    match: messages/events
    device_header: iothub-connection-device-id   # a system property IoT Hub sets
    seq_field: seq
```

- The tap reads every partition from the newest event on and commits nothing.
- `device_header` and the other header settings look in the event's application properties, then in the properties the service set.
- IoT Hub's built-in endpoint reads only with a shared access policy that has **ServiceConnect**. On a Standard hub that right also sends cloud-to-device messages and invokes direct methods; the tap does neither, but the key could. On a Basic hub those features don't exist.
- `reference/azure/builtin-rules.yaml` runs locally against the Event Hubs emulator, whose `messages-events` hub stands in for the built-in endpoint.
- `scripts/cloud-aws.sh up`, `run` and `down` run the same pipeline once on real AWS: IoT Core and its rule, a two-shard stream, the devices and the function local. The tap reads IoT Core over TLS with its own certificate, whose policy only lets it connect, subscribe and receive, and the stream through a role that may only read it. Every taggable piece carries `app=hopwake`.

## Azure Event Hubs

Setting up a real Azure IoT Hub pipeline, end to end: [docs/clouds.md](clouds.md).

The tap reads an Event Hubs namespace through its Kafka endpoint, as an ordinary `kafka` source: start it with `-kafka <namespace>.servicebus.windows.net:9093 -kafka-tls -kafka-sasl PLAIN -kafka-user '$ConnectionString'` and the namespace's connection string (a listen-only shared access policy) in `TAP_KAFKA_PASSWORD`. Where IoT Hub routes device messages to an event hub, the device is the system property IoT Hub adds:

```yaml
  - name: the event hub
    kind: kafka
    match: telemetry
    device_header: iothub-connection-device-id
    seq_field: seq
```

- Start the tap with `-kafka-max-version 2.4` (`TAP_KAFKA_MAX_VERSION`) against a real namespace: it closes the connection to a consumer group's coordinator when a client opens with newer request versions.
- Event Hubs hands Kafka readers the properties of messages sent over AMQP still AMQP-encoded, as IoT Hub routing sends them: the device ID arrives as a type byte and a length before the text. The tap reads such header values as the text they hold; a header that is valid UTF-8 is taken as it is.
- The event hub needs a consumer group for the tap (`hopwake-tap`, or the one `-group` names), or run it with `-group none`.
- IoT Hub's own broker is not open to other readers, so the first hop Hopwake sees is what the hub received, read from its built-in endpoint with an `eventhub` source (below), unless devices mark their sends (see Device marks).
- `reference/azure` is a pipeline shaped like IoT Hub routing to Event Hubs, run on Microsoft's Event Hubs emulator; `scripts/check-scenario.sh reference/azure/checks.env` runs the shared checks on it. The emulator starts only with its licence accepted (`ACCEPT_EULA=Y`).
- `scripts/cloud-azure.sh up`, `run` and `down` run it once on real Azure, in one resource group made from `reference/azure/cloud.json`: an S1 IoT hub with the telemetry route and a route to its built-in endpoint and a Standard namespace (Kafka needs Standard), the devices and the function local. Each device signs in as itself, with a key derived from a group key as a DPS group enrollment derives them.

## Schema registry sources

Where producers write through a schema registry (Confluent, or Apicurio in its compatible mode), each record starts with the ID of the schema it was written with. The tap reads that schema from the registry once and decodes the record to JSON, so everything else (shapes, checks, watch mode, mappings) works as for JSON. Each hop event records which schema it used (`readings-value v2 (id 7)`), so a shape change shows with the schema version that brought it.

```yaml
  - name: Avro readings
    kind: kafka
    match: readings.avro
    device_from_key: true
    time_field: time
    format: registry
    registry: {url: "http://schema-registry:8081"}
```

- A record whose schema ID the registry does not know, or that does not fit its schema, becomes an `op: error` hop event with the reason. Take the device from the key or a header so such records still count for their device.
- When the registry cannot be reached, schemas already read keep working. Records with a schema not read yet are not followed until the registry is back, and the tap's health shows them as missed at that hop.
- `reference/registry` is a pipeline with Avro and Protobuf through a Confluent Schema Registry; `scripts/check-scenario.sh reference/registry/checks.env` runs the shared checks on it.

## Carried trace context

Where the pipeline already carries a W3C `traceparent` with each message, in a Kafka header or an MQTT 5 user property, a source can use it as the journey ID:

```yaml
  - name: the bridge's topic
    kind: kafka
    match: telemetry.raw
    device_field: device_id
    seq_field: seq
    traceparent_from: traceparent
```

- A message with a valid `traceparent` takes its trace ID as the journey ID, and its hop events say `correlation: propagated`, so they join the spans of services that trace with the same context. One without, or with an invalid one, gets the ID derived from its device and sequence number, as on other sources.
- A carried ID and a derived one never match. Set `traceparent_from` on every hop of a route or on none. Hooks derive their IDs, so a route with a hook hop keeps deriving.
- MQTT 3.1.1 and Kinesis carry no headers, so only `kafka` and `mqtt` (MQTT 5) sources take it.

## Readings without a sequence number

With `time_field`, a reading is known by its tenant, device, message type and its own time. Two settings matter:

- **Message type.** One device can send several types with the same time, so the type is part of the journey ID.
- **Time precision.** `time_precision: 1s` at the top of the file rounds every reading's time down before it becomes part of the journey ID. Use it when a later hop keeps the time more coarsely than the device sends it, for example a time-series store with whole seconds. Hooks need the same precision (`HOPWAKE_TIME_PRECISION`).

A device that sends the same reading twice with the same time gives two hop events on one journey.

## Readings that change identity

Pipelines often swap the device's ID for another key on the way, such as a system or site ID from the asset registry. Hopwake follows the reading across the swap by learning the pair:

1. The service that does the lookup marks its hop with both IDs (`MarkTimeTeach` in the Go hook). The hop event carries `hopwake.device.alias` = `assetId:100046`.
2. The journey service publishes the pairs it has seen at `GET /api/aliases`.
3. Later hops name the alias instead of the device: a tap source with `device_alias: assetId`, or a hook calling `MarkTimeAlias`. Both look the alias up and place the reading on the device's journey.

Where a message on a topic already carries both IDs, the tap can learn the pair itself: `teach_alias: {kind: devAddr, field: devAddr}` on that source. The alias may be named at hops before the one that teaches it, as with a LoRaWAN network server and its gateways.

A reading whose alias is not known yet is counted as unparsed by the tap and retried by hooks. A hop that strips the message type takes `as_type`.

## Device marks

A device can say what it did with a reading: that it published it, or that it
kept it while offline. It does so in a small JSON message on its own MQTT
topic, which the tap reads and turns into a hop event. The device sends no
journey IDs; the tap derives them, exactly as for the reading. The C hook
(`pkg/hook/c`) writes these messages and keeps marks while the link is down.

```yaml
sources:
  - name: what the devices say they sent
    kind: device
    match: device.sent                      # the hop is device:device.sent
    topic: fleet/+/from/hopwake
    device_from_topic: fleet/{device}/from/hopwake
route:
  - hop: device:device.sent
    optional: true                       # only devices with new firmware mark
  - hop: mqtt:fleet/+/up/#
    via: device link
  ...
```

The device is the one its topic names, so with the usual broker ACLs (a
device may publish only under its own prefix) a device can only mark itself.

One message:

```json
{"v":1,"marks":[
  {"hop":"device.sent","op":"send","type":"telemetry.measurements.Measurement","time":1763460000750,"at":1763460000900},
  {"hop":"meter.sent","op":"store","seq":1683,"boot":"7"}
],"dropped":0}
```

| Field | Meaning |
| --- | --- |
| `hop` | The `match` of a device source whose `topic` this message came on |
| `op` | `send` (the device published the reading), `store` (it kept it, for example while offline) or `drop` (it threw the reading away) |
| `reason` | With `drop`: why, such as a full buffer |
| `type`, `time` | A reading known by its message type and its own time, in Unix milliseconds, as `time_field` finds it on the reading |
| `seq`, `boot` | A reading with a sequence number (and boot counter) instead |
| `at` | When the device did it, in Unix milliseconds. Used for the event's time when it lies within the last 24 hours of the tap's clock; otherwise the tap uses the time it received the message |
| `dropped` | Marks the device had to throw away since its last message, because its queue was full |

A device that marks its sends is judged from the device: when its readings
are marked sent but never reach the broker, Hopwake says they stop at the
`via` of the MQTT hop (above, the device link), not that the device is silent.

A gateway can mark on behalf of the devices behind it, on one topic per device
(`device_from_topic: sites/+/marks/{device}`). A gateway that stores and
forwards marks each reading `send`, `store` or `drop`, and its route step takes
`holds` (see [Hops that hold readings](#hops-that-hold-readings)).

## Route

The hops every reading should reach, in order:

```yaml
route:
  - hop: mqtt:plant/+/+/telemetry
  - hop: kafka:telemetry.raw
    via: bridge
  - hop: kafka:telemetry.normalized
    via: normaliser
    mapping:
      temperature_k: temp_c + 273.15
      pressure_pa: pressure_kpa * 1000
  - hop: hook:recorder.stored
    via: recorder
  - hop: hook:api.served
    via: api
    optional: true
```

| Field | Meaning |
| --- | --- |
| `hop` | A source's hop name, or a span rule's hop |
| `via` | The service that carries readings here from the hop before; stops are reported at it. On the first hop, only when a hook marks it: the service that marks it, such as an ingest service that refuses readings itself |
| `mapping` | How that service maps fields, as a person confirmed it: output field, then an input field optionally followed by `+ - * /` and a number |
| `label` | The hop's name in the journey view, in plain words ("Measurements topic"); the hop name is shown beneath it. Optional: without one the view shortens the hop name |
| `optional` | At the end of a route: happens only on demand (serving a reading to someone who asks); shown when it happens, never a reason for a stop. At the start: a hop only some devices report, such as their own marks; a device that reports it is judged from it. Optional hops come first or last, around at least one required hop. |
| `holds` | How long readings may wait at this hop before they go on, such as `30m` at an edge gateway that keeps readings while it cannot send. See below |
| `takes` | How much longer than usual readings may take to reach this hop, such as `1m` at a store that takes them in in batches. Readings on the route are judged that much later. A hop a store source reads already allows for its `every` and `lag` |

A step may also be written as just the hop name.

### Hops that hold readings

Some hops keep readings for a while on purpose: an edge gateway that stores and forwards, a queue that waits for its consumer. `holds` on such a step changes three things:

- **Held, not stopped.** Readings that reached the hop and not yet the next one are **held** while they have waited less than `holds`: the device is *held at* the service after the hop, it does not alert, and the fleet counts it apart from stops. Past `holds`, the same readings are a stop.
- **Late.** A reading that waited there longer than the grace and then went on counts as late. The device's verdict says how many, and how long the longest waited, even when its newest readings are fine.
- **Lost.** A reading that stayed at the hop, dropped there or kept longer than `holds`, counts as lost, with the reason the hop gave for dropping it when there was one.

Hopwake also keeps the copies of one reading together for as long as `holds` allows, so a reading that arrives an hour late is still the same reading. [The edge guide](guides/edge.md) shows all three.

### Routes per message type

Where services route by message type, a rules file holds several named routes, each for one or more type prefixes. A reading follows every route whose prefix matches its type.

```yaml
routes:
  - name: measurements
    types: [telemetry.measurements]
    steps:
      - hop: mqtt:fleet/+/up/#
      - hop: kafka:telemetry.measurements
        via: bridge
  - name: status
    types: [telemetry.status]
    steps: [...]
```

A type that no route covers is seen but never judged. The fleet API lists each such type once under `unrouted` (with how many devices send it and at which hops), and the fleet page says so beside the tap's health. Types a pipeline sends that no route follows on purpose go under `ignore_types`, by prefix like `types`:

```yaml
ignore_types: [sparkplug.NBIRTH, sparkplug.DBIRTH]   # Sparkplug's own messages
```

A typed route may set `color: "#2f6fdb"`, the channel's color in the journey view; routes without one take a color by their order.

`route:` stays valid and means every type. Each route is a **channel** in the journey view: the fleet shows how many devices are in trouble on each channel and can be narrowed to one, and the device page has one tab per channel. A device can be healthy on one channel and stopped on another. The Mappings page in the journey view proposes mappings from watched devices' readings, one channel at a time: each channel is paired only on its own message types, since channels that share a hop carry different fields. It shows them as YAML to paste on that route's step; a confirmed mapping belongs to the route it is written on.

## Device kinds

Devices differ in what they send and how often. A **profile** says how a kind of device behaves; the rules file assigns profiles to devices by ID pattern. Kinds are data, never code: every field is a parameter of one mechanism Hopwake has for all kinds.

```yaml
profiles: [profiles/gateway.yaml]   # relative to the rules file
devices:
  - {match: "SN*", profile: gateway} # path.Match patterns; the first match wins
```

```yaml
# profiles/gateway.yaml
profile: gateway
role: gateway             # device (default), gateway or child
silent_after: 1m          # the least a channel may stay quiet
channels:                 # named after routes; a single route: is the channel all
  measurements: {every: 5s}
  status: {on_change: true, heartbeat: 30s}
  meter: {every: 10s, optional: true}
```

- **Channels a kind expects.** Every channel listed is judged for every device of that kind. A channel with nothing at all in the window is reported as *silent on that channel*, since its last reading in the store. An `optional` channel is expected only from devices that have sent on it before.
- **How long a channel may stay quiet:** its `silent_after`, else three periods (`every`), else two heartbeats (`on_change` with `heartbeat`), and never less than the profile's `silent_after`.
- **One level of `extends`.** A profile may extend one other profile, which must be listed before it and extend nothing itself. Channels merge, the child's winning.
- A device no pattern matches is of the built-in `base` kind: it expects no channel in particular and is judged on whatever it is seen on, with one minute of silence allowed.

### Devices behind a gateway

Some devices report only through another one: a meter or battery behind an energy device, sensors behind a Sparkplug edge node, lamps behind a smart-home hub. Whether a device is behind a gateway depends on the fleet, not on the kind of device: the same meter can be a child here and talk to its backend directly elsewhere. So the gateway's profile says it, per channel:

```yaml
# profiles/gateway.yaml
profile: gateway
role: gateway
channels:
  meter: {every: 10s, optional: true, child: {id_field: status.serial, profile: subdevice}}
```

```yaml
# profiles/subdevice.yaml
profile: subdevice
role: child
```

- The tap reads the child's ID from each reading on that channel and tags the hop event with it (`hopwake.device.child`). Name exactly one place: `id_field`, a dotted path in the decoded payload; `id_header`, a Kafka header or MQTT 5 user property; or `id_from_topic`, a topic pattern with `{child}` at the level that names the child (`gw/{device}/{child}/up`; other levels are `+` or literal).
- Each child is judged on its own on that channel, at the channel's cadence, and appears in the fleet as a device of its own with its gateway named. The gateway itself is no longer judged on that channel; its device page lists the devices behind it.
- A child that is silent while its gateway is silent too says so: look at the gateway first.
- With sampling (`TAP_SAMPLE` above 1), a child's readings are sampled with its gateway's; give child channels a `silent_after` that allows for it.

In Docker Compose, the folder `HOPWAKE_PROFILES` names is mounted as `profiles/` next to the rules file, so list each file as `profiles/<name>.yaml`.

## Spans

Spans from services that already trace, sent to Hopwake's ingest, become hop events when they carry the device and sequence number:

```yaml
spans:
  - name: normaliser processing
    service: normaliser          # resource service.name
    span: process telemetry.raw  # span name; empty for any
    device_attr: device.id
    seq_attr: reading.seq
    hop: span:normaliser.process
```

A span with error status becomes an `error` hop event, with its status message or exception as the reason.

## Redact

```yaml
redact: [owner.email, readings.gps]
```

Dotted field paths a tap blanks out before it sends a watched device's payload anywhere.

## Groups

`groups:` names where a reading says which group its device belongs to, such as its plant, site or building. A group is a label beside the device, never part of the journey ID. The fleet page then shows the fleet by group, and a group whose devices fail together gets one verdict and one alert, instead of hundreds of device names.

```yaml
groups:
  - name: plant
    from_topic: plants/{group}/sensors/+/telemetry   # or field: plant_id
    alert_when: {share: 0.8, min_devices: 20, within: 5m}
```

- `from_topic` is written like the source's topic, `{group}` once (NATS subjects with dots); `field` reads a field of a JSON payload. Set exactly one.
- A device keeps the group it was last seen in. The tap reads the group from each reading it records, and the journey service keeps the latest per device.
- The fleet file can say it too, after each device: `dev-0001 plant=P-0142 line=L2`. A device the file groups stays in that group whatever its readings say, and a device that never reported counts in its group as never seen. A group only the fleet file names needs no entry here; it is judged with the default `alert_when`.
- A group fails together when at least `share` of its devices (default 0.8), and at least `min_devices` of them (default 20), stopped at the same place or went silent, all starting within `within` of each other (default 5m). That group gets one verdict, "plant P-0142 is silent: 846 of its 850 devices since 03:10:00 UTC", and its devices one alert. Devices of the group that fail on their own are told as before.
- A silence can name a group: `plant:P-0142`, or `plant:P-01*` ([alerts.md](alerts.md)).
- `reference/plants` runs twelve plants of 40 sensors; [the plants guide](guides/plants.md) cuts one plant's link.

## Store sources

Some stores take readings by themselves, with no code of the team's in between: Azure Data Explorer pulling from Event Hubs through its own data connection, or a database's own ingestion. A `store` source asks such a store, read-only, which readings arrived:

```yaml
  - name: rows Data Explorer ingested
    kind: store
    match: explorer                       # the hop: store:explorer
    store:
      driver: adx                         # postgres, sqlserver, adx or bigquery
      dsn_env: HOPWAKE_STORE_ADX          # the variable holding a read-only connection string
      database: Telemetry                 # adx only
      query: Readings | where ingestion_time() > {from} and ingestion_time() <= {to} | project device, seq, at = ingestion_time()
      every: 30s                          # how often to ask (default 30s)
      lag: 30s                            # ask for windows that ended this long ago (default 30s)
    device_field: device
    seq_field: seq
```

- The query takes one window of arrival time: `{from}` and `{to}` are its ends, as the store's own parameters. It returns one row per reading, with the columns `device_field` and `seq_field` (or `time_field`) name, and optionally `at`, when the row arrived, which times the hop.
- Ask by arrival time, not by the reading's own time, so late readings are found: `ingestion_time()` in Data Explorer, a column the database stamps in Postgres or SQL Server. BigQuery keeps no arrival time of its own: give the table a column such as `arrived TIMESTAMP DEFAULT CURRENT_TIMESTAMP()`, which BigQuery fills on a streaming insert or a Storage Write API write when the row leaves it out, and partition the table by it so each question reads only today's rows.
- `lag` leaves rows still being written to the next window; a window the store does not answer is asked again with the next.
- The tap sees a row up to `every` + `lag` after it arrived, so a route through the store is judged that much later; a store that takes readings in in batches, such as Data Explorer's data connections (minutes by default), needs `takes` on its step as well ([route steps](#route)).
- Connection strings: Postgres and SQL Server take their usual URL; Data Explorer takes a Kusto connection string. With no credentials in it, the tap signs in the usual Azure way (its workload's identity or `az` login); `Data Source=http://…` (the local emulator) takes no sign-in.
- BigQuery takes the project, or `project=…;location=…;endpoint=…` (`location` the dataset's, such as `europe-west3`; `endpoint` an emulator's, which takes no sign-in). The tap signs in the usual Google way: GKE's workload identity, `GOOGLE_APPLICATION_CREDENTIALS`, or gcloud's application default credentials. It needs `roles/bigquery.dataViewer` on the dataset and `roles/bigquery.jobUser` on the project. In the query, `{from}` and `{to}` become `@from` and `@to`, and `at` is a reserved word, so write ``AS `at` ``. Every question is a query BigQuery bills by the bytes it reads: partition the table by the arrival column, so a question reads only today's rows, and for a fleet that runs all month ask every minute or less often. On a real project, 67 questions in 16 minutes on a small partitioned table were billed nothing.
- `reference/dataflow` runs a Dataflow job that writes to BigQuery, on emulators; [the Dataflow guide](guides/dataflow.md) follows one reading into BigQuery.
- `reference/stores` runs a warehouse on Postgres and Data Explorer on Microsoft's emulator; [the stores guide](guides/stores.md) follows one reading into both.

## OPC UA sources

An `opcua` source reads controllers' OPC UA servers directly, read-only: one session per server, a subscription with a monitored item per node. Each change of a node's value is a reading, `{"device": "<server>/<node>", "value": …, "source_time": …}`, read with the usual fields:

```yaml
  - name: what the controllers hold
    kind: opcua
    match: controllers                      # the hop: opcua:controllers
    opcua:
      servers:
        - {name: plc-1, endpoint: "opc.tcp://plc-1:4840"}
      nodes: ["ns=3;s=SlowUInt1", "ns=3;s=SlowUInt2"]
      user: hopwake-tap                     # empty: anonymous
      password_env: HOPWAKE_OPCUA_PASSWORD
      interval: 1s                          # how often the server samples each node
      security: sign_and_encrypt            # none (default), sign or sign_and_encrypt
      policy: Basic256Sha256                # the default; or Aes128_Sha256_RsaOaep, Aes256_Sha256_RsaPss
    device_field: device
    seq_field: value                        # a counter; or time_field: source_time
```

- The tap browses, reads and subscribes; it never writes or calls methods. Give it a user with those rights only ([tap](tap.md)).
- A node's name in the device is the last part of its ID: `ns=3;s=SlowUInt1` → `SlowUInt1`.
- A gateway that forwards the same values over MQTT or Kafka is then followed hop by hop when it forwards the same fields.
- With `security: sign` or `sign_and_encrypt`, the tap shows each server its application certificate, `urn:hopwake:tap`, from `TAP_OPCUA_CERT` and `TAP_OPCUA_KEY` ([tap](tap.md)); the server's admin trusts it once. Without them the tap makes a certificate for each run, which a server must trust again after every restart: for trying things out. The user's password is then sent encrypted.
- Make a certificate to keep with OpenSSL (RSA 2048, the application URI as a subject alternative name):

  ```bash
  openssl req -x509 -newkey rsa:2048 -nodes -days 730 -keyout tap-key.pem -out tap-cert.pem \
    -subj "/O=Hopwake/CN=Hopwake tap" -addext "subjectAltName=URI:urn:hopwake:tap" \
    -addext "keyUsage=digitalSignature,nonRepudiation,keyEncipherment,dataEncipherment" \
    -addext "extendedKeyUsage=clientAuth,serverAuth"
  ```
- `reference/opcua` runs two simulated controllers and a gateway; [the OPC UA guide](guides/opcua.md) follows one value through it.

## Alerts

`alerts:` tells people when a device stops or goes silent, and when it is
back: after the stop has lasted `after` (default `5m`), never in
the first `quiet_after_start` (default `10m`) after the journey service
starts, one message per channel, state and place, to a generic `webhook`,
`slack`, `teams` or `email`. URLs and passwords come from environment
variables the entries name. See [alerts.md](alerts.md).

```yaml
alerts:
  after: 5m
  send:
    - {kind: webhook, url_env: HOPWAKE_ALERT_WEBHOOK_URL}
```
