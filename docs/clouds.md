# Following AWS IoT Core and Azure IoT Hub pipelines

Hopwake follows a managed IoT cloud from what the cloud delivers, read-only:
on AWS it reads IoT Core's broker and the Kinesis stream a rule writes to; on
Azure it reads event hubs that IoT Hub's routes deliver to. Devices, rules and
the pipeline's own routes do not change. This page says what each cloud needs,
how the tap reads it, what one reading looks like at each hop, and what
running both for real showed.

## AWS IoT Core with a Kinesis rule

```
device ──MQTT over TLS──► IoT Core ──rule──► Kinesis stream ──► consumer (Lambda) ──► store
                             ▲                    ▲                     │
                     tap: subscribes       tap: GetRecords         hook mark (optional)
                     with its own cert     with a read-only role
```

### What the tap reads

| Hop | Source kind | Device and sequence from |
| --- | --- | --- |
| `mqtt:plant/+/+/telemetry` | `mqtt` on IoT Core's endpoint | the payload (`device_field`, `seq_field`) or the topic |
| `kinesis:<stream>` | `kinesis` | the partition key the rule sets (`device_from_key: true`), the sequence from the payload |
| `hook:store.stored` | `hook` | the consumer's `hook.Mark` call |

```yaml
tenant: aws
sources:
  - name: devices, at the IoT Core broker
    kind: mqtt
    match: plant/+/+/telemetry
    device_field: device_id
    seq_field: seq
  - name: the rule's Kinesis stream
    kind: kinesis
    match: hopwake-telemetry
    device_from_key: true
    seq_field: seq
  - name: the function, after storing
    kind: hook
    match: store.stored
route:
  - hop: mqtt:plant/+/+/telemetry
  - hop: kinesis:hopwake-telemetry
    via: iot-rule
  - hop: hook:store.stored
    via: store
```

One reading at each hop, from the real run:

| Hop | What arrives |
| --- | --- |
| IoT Core | topic `plant/site-01/dev-00003/telemetry`, payload `{"device_id":"dev-00003","seq":61,"temp_c":21.4,...}` |
| Kinesis | the same payload plus `"thing":"dev-00003"` (the rule's `SELECT *, topic(3) AS thing`), partition key `dev-00003` |
| Store | the consumer calls `hook.Mark(ctx, hook.Store, "dev-00003", 61)` |

Every hop derives the same journey ID from tenant, device and sequence number,
so the three hop events are one journey.

### What the tenant sets up

Nothing in the data path changes. For the tap:

1. **An IoT certificate and policy** that may only read. The client ID must
   start with `hopwake-tap-` (set `TAP_MQTT_CLIENT_ID`):

   ```json
   {"Version":"2012-10-17","Statement":[
     {"Effect":"Allow","Action":"iot:Connect","Resource":"arn:aws:iot:<region>:<account>:client/hopwake-tap-*"},
     {"Effect":"Allow","Action":"iot:Subscribe","Resource":"arn:aws:iot:<region>:<account>:topicfilter/plant/*"},
     {"Effect":"Allow","Action":"iot:Receive","Resource":"arn:aws:iot:<region>:<account>:topic/plant/*"}]}
   ```

   IoT Core disconnects a client that subscribes outside its policy, so the
   rules file's MQTT filters must fall under `topicfilter/...`.
2. **An IAM role or user that may only read the stream**:

   ```json
   {"Version":"2012-10-17","Statement":[{"Effect":"Allow",
     "Action":["kinesis:ListShards","kinesis:GetShardIterator","kinesis:GetRecords"],
     "Resource":"arn:aws:kinesis:<region>:<account>:stream/<stream>"}]}
   ```
3. **Optionally, one hook call** in the consumer, to see the stored hop.

### The tap's settings

```
TAP_MQTT=mqtts://<prefix>-ats.iot.<region>.amazonaws.com:8883
TAP_MQTT_CERT=/etc/hopwake/certs/tap.pem
TAP_MQTT_KEY=/etc/hopwake/certs/tap.key
TAP_MQTT_CLIENT_ID=hopwake-tap-1
TAP_KINESIS_REGION=<region>
AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN   (the read-only role's, or any usual AWS credential source)
```

The broker's certificate chains to Amazon Root CA 1, which the image already
trusts, so `TAP_MQTT_CA` is not needed.

### Limits

- IoT Core bills per message delivered: every reading the tap receives is one
  more delivery. Sampling does not reduce it (the tap counts every reading).
- One tap reads every shard of a stream; Kinesis is not split across taps.
- The tap reads from the newest record, never the stream's history, and one
  read per shard a second, within Kinesis's limit of five.

## Azure IoT Hub routing to Event Hubs

IoT Hub speaks MQTT to devices, but it is not a broker anyone else can
subscribe to: a device publishes only to `devices/{its id}/messages/events/`
and may subscribe only to messages the cloud sends to it. Device data leaves
the hub through its built-in endpoint (AMQP) or through routes to endpoints
the tenant adds. So the tap reads the built-in endpoint over AMQP, and the
pipeline's event hubs over their Kafka endpoint.

```
device ──MQTT/TLS, as itself──► IoT Hub ─route builtin (condition: true)──────► built-in endpoint      ◄── tap (AMQP)
                                         └route telemetry (the pipeline's own)─► event hub "telemetry"  ◄── tap (Kafka)
                                                                                     └──► consumer (Function) ──► store
```

The built-in endpoint holds everything the hub received and becomes the
route's first hop. It is part of the hub's price: IoT Hub bills a device
message once, on the way in, however many routes it takes. A copy in an event
hub of Hopwake's would double the Event Hubs ingress and throughput instead,
which at fleet scale costs about as much as the pipeline's own event hub. Once a hub has routes, the built-in endpoint gets messages only
through a route to it (`builtin` here) or the fallback route.

### What the tap reads

```yaml
tenant: azure
sources:
  - name: what IoT Hub received, from its built-in endpoint
    kind: eventhub
    match: messages/events
    device_header: iothub-connection-device-id
    seq_field: seq
  - name: the event hub the telemetry route delivers to
    kind: kafka
    match: telemetry
    device_header: iothub-connection-device-id
    seq_field: seq
  - name: the function, after storing
    kind: hook
    match: store.stored
route:
  - hop: eventhub:messages/events
  - hop: kafka:telemetry
    via: iothub-route
  - hop: hook:store.stored
    via: store
```

Over AMQP the tap gets IoT Hub's system properties as values, so
`iothub-connection-device-id` reads as the device ID directly.

A record as the tap read it from `telemetry` over Kafka in the real run:

```
key:     (empty)
value:   {"device_id":"dev-00005","site":"site-01","seq":1,"temp_c":19.38,...}
headers: iothub-connection-device-id   = "\xa1\tdev-00005"      AMQP str8: type byte, length, text
         iothub-enqueuedtime           = 0x83 + 8 bytes          AMQP timestamp, milliseconds
         iothub-message-source         = "\xa1\tTelemetry"
         iothub-connection-auth-method = {"scope":"device","type":"sas","issuer":"iothub"}
```

IoT Hub sends routed messages to Event Hubs over AMQP, and Event Hubs hands
the AMQP-encoded values to Kafka readers as they are. The tap reads a header
value that is not valid UTF-8 and holds exactly one AMQP string, symbol,
binary, integer or timestamp as the text it holds; plain text headers are
never changed. The record key is empty: IoT Hub chooses the partition from
the device, but does not set a Kafka key.

### What the tenant sets up

1. **A route to the built-in endpoint** (`events`) with the condition
   `true`, if the hub has routes and its fallback route is off, and a
   **consumer group** there for the tap (`hopwake`). A hub has up to 20.
2. **A shared access policy with ServiceConnect only** (`hopwake-read`) for
   the built-in endpoint: the only right that reads it, used in the hub's
   Event Hub-compatible connection string. On a Standard hub ServiceConnect
   also sends cloud-to-device messages and invokes direct methods; the tap
   does neither, but the key could, so the tenant should know. On a Basic
   hub those features don't exist.
3. **A listen-only shared access policy** on the Event Hubs namespace, for
   the pipeline's own event hub, and a consumer group there, or
   `TAP_GROUP=none`. Kafka on Event Hubs needs the Standard tier or above.
   Event Hubs allows five readers per partition in a consumer group, and a
   reader without a group may count against `$Default`'s: where the
   pipeline's own consumers already read `$Default`, give the tap a
   consumer group of its own.
4. **Optionally, one hook call** in the consumer, to see the stored hop.

The ARM template the real run uses is `reference/azure/cloud.json`: the hub
with both routes and the tap's consumer group, the namespace and its
`telemetry` event hub, a send-only rule for the hub and a listen-only rule
for the tap. `scripts/cloud-azure.sh up` adds the `hopwake-read` policy.

### The tap's settings

```
TAP_KAFKA=<namespace>.servicebus.windows.net:9093
TAP_KAFKA_TLS=true
TAP_KAFKA_SASL=PLAIN
TAP_KAFKA_USER=$ConnectionString
TAP_KAFKA_PASSWORD=<the listen-only connection string>
TAP_KAFKA_MAX_VERSION=2.4
TAP_MQTT=                       (empty: there is no broker to subscribe to)
TAP_EVENTHUB=<the hub's Event Hub-compatible endpoint with hopwake-read's key and EntityPath>
TAP_EVENTHUB_GROUP=hopwake
```

`TAP_KAFKA_MAX_VERSION=2.4` matters: the namespace closes the connection to a
consumer group's coordinator when a client opens with newer request versions,
so without it the tap never joins its group. Clients of the pipeline's own
that read Event Hubs over Kafka meet the same.

### Limits

- The first hop is what IoT Hub received, not the device's send. To see the
  device's side too, devices can mark their sends (see `docs/rules.md`,
  Device marks).
- Reading the built-in endpoint needs a ServiceConnect key (see above).
- Routes deliver at least once and IoT Hub may batch: a reading can arrive
  at an event hub some seconds after the device sent it.

## Running them for real

`scripts/cloud-aws.sh`, `scripts/cloud-azure.sh` and `scripts/cloud-gcp.sh` run the reference
pipelines once on the real clouds, each with `up`, `run` and `down`:

| | AWS | Azure |
| --- | --- | --- |
| `up` creates | Kinesis stream (2 shards), IoT Core rule, rule role, read-only role, two certificates with policies | one resource group from `reference/azure/cloud.json`, 10 device identities |
| `run` | devices, consumer and Hopwake locally against the cloud, faults at 120 s, the shared checks | the same |
| `down` deletes | everything `up` made, then lists anything still tagged | the resource group (refused unless tagged) |
| Tagged | `app=hopwake` on every taggable piece | `app=hopwake` on the group and every resource |
| Region | `AWS_REGION`, default `eu-central-1` | `AZURE_LOCATION`, default `germanywestcentral` |

`scripts/cloud-gcp.sh` runs `reference/pubsub` against Pub/Sub in `GCP_PROJECT`: `up` turns on the Pub/Sub API and makes the service account `hopwake-tap` with a custom role holding only `pubsub.subscriptions.create`, `.get`, `.consume` and `pubsub.topics.attachSubscription`; the tap signs in as it by impersonation, with no key. `run` makes the topics and the pipeline's subscriptions, and the tap makes its own (`hopwake-tap.<topic>`, labelled `app=hopwake`). `down` deletes all of it. A run of 15 minutes stays inside Pub/Sub's free 10 GiB a month. On a real project, checks 1, 2, 3 and 7 pass, as on the emulator.

`scripts/cloud-gcp-dataflow.sh` runs `reference/dataflow` on a project of yours, with Hopwake itself on GKE Autopilot: `up` makes a network, the cluster, an Artifact Registry repository for Hopwake's images, a bucket for Dataflow, the topics, subscription and BigQuery table, and the job's service account; it grants the tap's roles (the same custom role, BigQuery job user and data viewer) to its Kubernetes service account, so it signs in with no key. `run` installs the Helm chart with internal load balancers for the collector and the journey service, launches the job on Dataflow (one streaming worker), runs the devices on your machine, and then the shared checks; on a real project checks 1, 2, 3 and 7 pass. `down` deletes all of it, Hopwake's volumes first, since a cluster's disks outlive it. A two-hour run costs about a dollar.

The [AWS](guides/aws.md) and [Azure](guides/azure.md) guides each follow one reading through a captured run, hop by hop, with what Hopwake said about the planted faults and what the run cost.

The local variants (`reference/aws` on kinesis-mock, `reference/azure` on
the Event Hubs emulator) pass the same checks. The Azure stand-in now delivers
as the real service does: an empty key, the partition by device and the
headers AMQP-encoded, so local runs catch what the emulator alone would hide.
