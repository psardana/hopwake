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
| `kind` | `mqtt`, `kafka`, `kinesis`, `eventhub`, `hook` or `device` |
| `match` | MQTT topic filter (`+`, `#`), Kafka topic, Kinesis stream name, or a hook's or device hop's name |
| `topic` | Device sources only: the MQTT topic filter the device marks arrive on |
| `device_from_topic` | MQTT and device sources: the topic with `{device}` in place of the device level |
| `device_field` | Field holding the device (a dotted path such as `meta.serial` works) |
| `device_header` | Kafka header or MQTT user property holding the device |
| `device_from_key` | Kafka and Kinesis: the record key, or the partition key, is the device |
| `device_alias` | The device found above is an alias of this kind (for example `systemId`), not the device itself; see below |
| `seq_field` | Field holding the device's sequence number |
| `seq_from` | Header or user property holding the sequence number |
| `boot_field`, `boot_from` | Optional boot counter or boot ID, from a field or a header, so a reboot does not reuse journey IDs |
| `time_field` | No sequence number: the field holding the reading's own time; a comma-separated list is tried in order |
| `format` | `json` (default), `protobuf`, `sparkplug` (see below), or `registry`: records in a schema registry's wire format (a zero byte and the schema's ID before the payload), Avro, Protobuf or JSON Schema |
| `registry` | Registry only: `url`, and `user` and `password_env` (the environment variable holding the password) for a registry that needs them. The tap reads each schema once, by ID, with read-only access; the record's type is the Avro record's or Protobuf message's full name |
| `type_from` | JSON only: the Kafka header or MQTT 5 user property naming each message's type, for routes by type |
| `proto` | Protobuf only: `path` (a directory of `.proto` files, relative to the rules file) and either `type_from` (the header or user property naming each message's type) or `type` (one fixed type) |
| `as_type` | The message type to count readings as, where this hop no longer carries the original one |
| `schema` | Optional JSON Schema file the payloads are declared to follow, relative to the rules file |
| `validate_every` | Check one reading in N against the schema (default 1) |
| `role` | Empty, `dead-letter` or `aggregate` |
| `rejects` | Dead letters: the route hop their readings never reached |
| `reason_header` | Dead letters: the Kafka header that says why |
| `window_header` | Aggregates: the Kafka header carrying the window record |

Set exactly one of `device_from_topic`, `device_field`, `device_header` and `device_from_key`, and exactly one of `seq_field`, `seq_from` and `time_field`. Hook sources take only `name`, `kind` and `match`; the service passes the device and sequence number itself. Device sources take `name`, `kind`, `match`, `topic` and `device_from_topic`; see [Device marks](#device-marks). Aggregate sources take no device, sequence or schema fields.

A payload that breaks its declared schema becomes a hop event with `op: error` and a short reason, such as `pressure_kpa: got string, want number`. The reading still counts as having reached the hop.

## Protobuf sources

```yaml
- name: EMS devices
  kind: mqtt
  match: fleet/+/from/ems/#
  device_from_topic: fleet/{device}/from/ems/#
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

An `eventhub` source reads one event hub over AMQP. Its main use is Azure IoT Hub's built-in endpoint (`messages/events`), which speaks AMQP only: reading it there needs no copy of the messages in an event hub of Hopwake's (ADR 0031). `match` is the hop's name; the event hub itself is the one the connection string names (`EntityPath`), given in `TAP_EVENTHUB`, with the consumer group in `TAP_EVENTHUB_GROUP`. A rules file has at most one.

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

Pipelines often swap the device's ID for another key on the way, such as a system or site ID from master data. Hopwake follows the reading across the swap by learning the pair:

1. The service that does the lookup marks its hop with both IDs (`MarkTimeTeach` in the Go hook). The hop event carries `hopwake.device.alias` = `systemId:100046`.
2. The journey service publishes the pairs it has seen at `GET /api/aliases`.
3. Later hops name the alias instead of the device: a tap source with `device_alias: systemId`, or a hook calling `MarkTimeAlias`. Both look the alias up and place the reading on the device's journey.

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
    match: ems.sent                      # the hop is device:ems.sent
    topic: fleet/+/from/hopwake
    device_from_topic: fleet/{device}/from/hopwake
route:
  - hop: device:ems.sent
    optional: true                       # only devices with new firmware mark
  - hop: mqtt:fleet/+/from/ems/#
    via: device link
  ...
```

The device is the one its topic names, so with the usual broker ACLs (a
device may publish only under its own prefix) a device can only mark itself.

One message:

```json
{"v":1,"marks":[
  {"hop":"ems.sent","op":"send","type":"ems.measurements.Measurement","time":1763460000750,"at":1763460000900},
  {"hop":"meter.sent","op":"store","seq":1683,"boot":"7"}
],"dropped":0}
```

| Field | Meaning |
| --- | --- |
| `hop` | The `match` of a device source whose `topic` this message came on |
| `op` | `send` (the device published the reading) or `store` (it kept it, for example while offline) |
| `type`, `time` | A reading known by its message type and its own time, in Unix milliseconds, as `time_field` finds it on the reading |
| `seq`, `boot` | A reading with a sequence number (and boot counter) instead |
| `at` | When the device did it, in Unix milliseconds. Used for the event's time when it lies within the last 24 hours of the tap's clock; otherwise the tap uses the time it received the message |
| `dropped` | Marks the device had to throw away since its last message, because its queue was full |

A device that marks its sends is judged from the device: when its readings
are marked sent but never reach the broker, Hopwake says they stop at the
`via` of the MQTT hop (above, the device link), not that the device is silent.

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
| `via` | The service that carries readings here from the hop before; stops are reported at it |
| `mapping` | How that service maps fields, as a person confirmed it: output field, then an input field optionally followed by `+ - * /` and a number |
| `label` | The hop's name in the journey view, in plain words ("Measurements topic"); the hop name is shown beneath it. Optional: without one the view shortens the hop name |
| `optional` | At the end of a route: happens only on demand (serving a reading to someone who asks); shown when it happens, never a reason for a stop. At the start: a hop only some devices report, such as their own marks; a device that reports it is judged from it. Optional hops come first or last, around at least one required hop. |

A step may also be written as just the hop name.

### Routes per message type

Where services route by message type, a rules file holds several named routes, each for one or more type prefixes. A reading follows every route whose prefix matches its type.

```yaml
routes:
  - name: measurements
    types: [ems.measurements]
    steps:
      - hop: mqtt:fleet/+/from/ems/#
      - hop: kafka:ems.measurements
        via: bridge
  - name: status
    types: [ems.status]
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
profiles: [profiles/controller.yaml]   # relative to the rules file
devices:
  - {match: "EMS*", profile: controller} # path.Match patterns; the first match wins
```

```yaml
# profiles/controller.yaml
profile: controller
role: gateway             # device (default), gateway or child
silent_after: 1m          # the least a channel may stay quiet
channels:                 # named after routes; their message types are the routes'
  measurements: {every: 5s}
  status: {on_change: true, heartbeat: 30s}
  wallbox: {every: 10s, optional: true}
```

- **Channels a kind expects.** Every channel listed is judged for every device of that kind. A channel with nothing at all in the window is reported as *silent on that channel*, since its last reading in the store. An `optional` channel is expected only from devices that have sent on it before.
- **How long a channel may stay quiet:** its `silent_after`, else three periods (`every`), else two heartbeats (`on_change` with `heartbeat`), and never less than the profile's `silent_after`.
- **One level of `extends`.** A profile may extend one other profile, which must be listed before it and extend nothing itself. Channels merge, the child's winning.
- A device no pattern matches is of the built-in `base` kind: it expects no channel in particular and is judged on whatever it is seen on, with one minute of silence allowed.

### Devices behind a gateway

Some devices report only through another one: a wallbox or battery behind an energy controller, sensors behind a Sparkplug edge node, lamps behind a smart-home hub. Whether a device is behind a gateway depends on the fleet, not on the kind of device: the same wallbox can be a child here and talk to its backend directly elsewhere. So the gateway's profile says it, per channel:

```yaml
# profiles/controller.yaml
profile: controller
role: gateway
channels:
  wallbox: {every: 10s, optional: true, child: {id_field: status.serial, profile: subdevice}}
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

## Alerts

`alerts:` tells people when a device stops or goes silent, and when it is
back (ADR 0034): after the stop has lasted `after` (default `5m`), never in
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
