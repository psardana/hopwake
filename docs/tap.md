# Running the tap against a real broker and cluster

The tap only reads. It subscribes to MQTT like any other client, at QoS 0,
and reads Kafka without ever producing. This page lists what it needs to do
that on a broker and cluster that are locked down.

## Settings

| Setting | Flag | Environment |
| --- | --- | --- |
| MQTT broker URL; `ssl://` or `mqtts://` for TLS | `-mqtt` | `TAP_MQTT` |
| MQTT username | `-mqtt-user` | `TAP_MQTT_USER` |
| MQTT password | | `TAP_MQTT_PASSWORD` |
| CA that signed the broker's certificate (PEM), when not a public one | `-mqtt-ca` | `TAP_MQTT_CA` |
| MQTT client certificate and key (PEM), for brokers that check client certificates | `-mqtt-cert`, `-mqtt-key` | `TAP_MQTT_CERT`, `TAP_MQTT_KEY` |
| Join an MQTT 5 shared subscription group, so several taps split the messages | `-mqtt-share` | `TAP_MQTT_SHARE` |
| Kafka bootstrap servers | `-kafka` | `TAP_KAFKA` |
| Kafka SASL mechanism: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` | `-kafka-sasl` | `TAP_KAFKA_SASL` |
| Kafka username | `-kafka-user` | `TAP_KAFKA_USER` |
| Kafka password | | `TAP_KAFKA_PASSWORD` |
| Kafka over TLS | `-kafka-tls` | `TAP_KAFKA_TLS=true` |
| CA that signed the brokers' certificates (PEM) | `-kafka-ca` | `TAP_KAFKA_CA` |
| Kafka client certificate and key (PEM), for clusters that authenticate by TLS, such as Strimzi users of type `tls` | `-kafka-cert`, `-kafka-key` | `TAP_KAFKA_CERT`, `TAP_KAFKA_KEY` |
| Kafka consumer group; `none` reads without one | `-group` | `TAP_GROUP` |
| Send hop events for one reading in N (counters always cover all) | `-sample` | `TAP_SAMPLE` |
| MQTT messages the tap may hold before it drops them, counted as its own misses (default 20,000) | `-mqtt-queue` | `TAP_MQTT_QUEUE` |
| Records per Kafka partition kept for consumer-group hops (default 200,000, about 27 MB a partition, at most a quarter more while it trims); a group further behind is counted as the tap's own misses, never as the sink's losses | `-group-keep` | `TAP_GROUP_KEEP` |
| RabbitMQ AMQP URL for `rabbitmq` sources, with the tap's user and password (`amqps://` for TLS) | | `TAP_RABBITMQ` |
| Messages the tap's own RabbitMQ queue may hold before the broker drops its oldest (default 100,000) | | `TAP_RABBITMQ_QUEUE` |
| NATS URL for `nats` and `jetstream` sources, with the tap's user and password if it signs in that way (`tls://` for TLS) | | `TAP_NATS` |
| NATS credentials file (a user JWT and its NKey seed), where the tap signs in with one | | `TAP_NATS_CREDS` |
| Name of the tap's consumer on each JetStream stream it reads (default `hopwake-tap`; give each tap its own) | | `TAP_NATS_NAME` |
| Messages a core NATS subscription may hold before NATS drops them, counted as the tap's own misses (default 100,000) | | `TAP_NATS_PENDING` |
| Google Cloud project of the `pubsub` sources' topics; credentials come the usual Google Cloud way (`GOOGLE_APPLICATION_CREDENTIALS`, or the workload's own identity) | | `TAP_PUBSUB_PROJECT` |
| Prefix of the subscriptions the tap makes, `<name>.<topic>` (default `hopwake-tap`; give each tap its own) | | `TAP_PUBSUB_NAME` |
| The Pub/Sub emulator, for local runs | | `PUBSUB_EMULATOR_HOST` |
| The tap's OPC UA application certificate and its RSA key (PEM), for `opcua` sources that sign or encrypt; without them the tap makes one for each run | | `TAP_OPCUA_CERT`, `TAP_OPCUA_KEY` |
| Event hub over AMQP for an `eventhub` source (Azure IoT Hub's built-in endpoint): its connection string with `EntityPath` | | `TAP_EVENTHUB` |
| Consumer group on that event hub | | `TAP_EVENTHUB_GROUP` |
| Token for the journey service's watch list and aliases ([access.md](access.md)) | | `TAP_TOKEN` |

Passwords are read only from the environment, so they never show in a
process list.

## The rights it needs

**MQTT:** read (subscribe) on the topic filters in the rules file, and the
device mark topics if there are any. No publish rights. Several taps that
split the messages (`TAP_MQTT_SHARE`) subscribe to `$share/<group>/<filter>`;
on brokers that check the full topic, such as HiveMQ's security extensions,
allow that form as well. A broker that
refuses a filter is logged at start:
`mqtt: the broker refused plant/# (reason 0x87); check the tap's read rights`.

**Kafka, without a consumer group** (`TAP_GROUP=none`): `Read` and
`Describe` on each topic in the rules file, nothing else. The tap reads
every partition itself, from the end, and commits nothing, so it leaves no
trace in the cluster. This is the smallest grant and the right start for a
QA or production cluster.

**RabbitMQ:** configure, write and read on queues matching `^hopwake\.`, and read on each exchange in the rules file. RabbitMQ delivers only to queues, so the tap binds an exclusive, auto-deleted queue of its own to each exchange; with these rights it cannot publish, read the pipeline's queues or declare other queues. Its queue holds at most `TAP_RABBITMQ_QUEUE` messages (100,000), dropping its oldest past that, which never affects the pipeline's publishers.

**NATS:** subscribe on the subjects of the `nats` sources and on `_INBOX_hopwake.>`, the tap's own reply prefix. Give it no subscribe right on subjects that JetStream publishers write to: its subscription there would slow their errors ([rules](rules.md#nats-sources)). For each `jetstream` source, publish on the consumer API for the tap's own consumer on that stream, and nothing else:

```
$JS.API.CONSUMER.CREATE.<stream>.hopwake-tap
$JS.API.CONSUMER.CREATE.<stream>.hopwake-tap.>
$JS.API.CONSUMER.DELETE.<stream>.hopwake-tap
$JS.API.CONSUMER.INFO.<stream>.hopwake-tap
$JS.API.CONSUMER.MSG.NEXT.<stream>.hopwake-tap
```

With these it cannot publish to the pipeline's subjects, pull from the pipeline's consumers or change them. Its consumer acks nothing, keeps its state in memory, and is removed by the server two minutes after the tap goes. `reference/nats/nats.conf` grants exactly these rights.

**BigQuery** (store sources): `roles/bigquery.dataViewer` on the dataset and `roles/bigquery.jobUser` on the project, to run its read-only queries.

**Pub/Sub:** where the tap makes its own subscriptions, `pubsub.subscriptions.create` on the project, `pubsub.topics.attachSubscription` on each topic it reads, and `pubsub.subscriptions.get` and `pubsub.subscriptions.consume` on its subscriptions. A custom role with those four permissions does it; `roles/pubsub.subscriber` on the topics covers all but `create`. Where the subscriptions are made for it (`subscription` in the rules file), `roles/pubsub.subscriber` on those subscriptions is all it needs. It never publishes, and never reads the pipeline's subscriptions.

**Store sources:** a read-only login that may run the source's query and nothing else: `SELECT` on the table in Postgres or SQL Server; in Data Explorer the `viewer` role on the database, for the tap's managed identity or app.

**OPC UA:** a user that may browse, read and subscribe to the nodes in the rules file, nothing more. The tap never writes a node or calls a method. On Microsoft's OPC PLC that is the default, non-privileged user; other servers set it per node or per role.

**Kafka, with a consumer group:** also `Read` on that group. Several taps
in one group split the partitions between them.

**Consumer groups followed as hops** (`group` sources, such as a Kafka
Connect sink or a Flink job): also `Describe` on each of those groups, to read
their committed offsets. The tap never joins them or commits for them.

Neither needs `Write`, `Create`, `Alter` or `IdempotentWrite`. The rig in
`reference/qa` grants exactly these rights and checks that writing is
refused (`scripts/qa-tap.sh --rights`).

## Checking that it changes nothing

Read-only rights keep the tap from writing, but a reader can still change how a pipeline behaves: on NATS, a subscription makes a JetStream publish that no stream takes wait for its timeout instead of failing at once ([rules](rules.md#nats-sources)). `scripts/check-beside.sh <scenario>` publishes the way the pipeline's own publishers do, with the tap running and then stopped, and compares how long each publish takes and how it ends. On MQTT, Kafka, RabbitMQ and Pub/Sub nothing changes; on NATS only that one case does.

## Brokers that want a client certificate

Where devices sign in to the broker with their own certificate (mutual TLS),
give the tap a certificate of its own from the same CA, with
`TAP_MQTT_CERT` and `TAP_MQTT_KEY`, and no password. Brokers usually take
the certificate's common name as the user, as Mosquitto does with
`use_identity_as_username`, so the read-only grant above goes to that name.
Do not reuse a device's certificate: it carries a device's publish rights.

`scripts/qa-tap.sh --mtls` runs the rig that way: devices and the tap on a
listener that requires certificates, each with its own. It checks that the
tap's certificate signs in but may not publish, that the devices' may, and
that a client without a certificate, or with one from another CA, is turned
away. AWS IoT Core works the same way: the tap gets its own certificate and
a policy that allows only connect, subscribe and receive
(`scripts/cloud-aws.sh`).

## More than one tap

One tap reads MQTT in a single loop, and Kafka in another. When one is not
enough:

- MQTT: start several taps with the same `TAP_MQTT_SHARE`. The broker hands
  each message to one of them.
- Kafka: give them one `TAP_GROUP`, so each reads some of the partitions.
- Taps that split traffic still agree on journey IDs and on sampling, since
  both come from the reading itself.

A tap that cannot keep up drops messages from its own queue rather than slow
the broker down, and says so in its health reports. The journey view then
treats those hops as not fully watched, instead of blaming the pipeline.
`scripts/qa-tap.sh` measures where that starts on a given machine.
