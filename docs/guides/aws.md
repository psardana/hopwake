# Follow a reading through AWS IoT Core and Kinesis

**Level:** intermediate · **Time:** about 30 minutes · **Cost:** a few cents · **Scenario:** [`reference/aws`](../../reference/aws/), run by [`scripts/cloud-aws.sh`](../../scripts/cloud-aws.sh)

Ten devices publish JSON readings to AWS IoT Core over TLS with a client certificate. An IoT Core rule writes each reading into a Kinesis stream keyed by the device, and a function, Lambda-like, reads the stream and stores what it gets. A readings API serves what was stored, and a dashboard shows it.

Managed clouds are where a reading most often disappears without a trace: a rule's SQL that no longer matches, a stream that throttles, a function that drops a record. In this guide we follow **one real reading** through real IoT Core and Kinesis, with Hopwake reading both read-only, and then watch the rule and the function each lose a device's readings.

**What you'll learn**

- how a tap reads IoT Core's broker with a certificate of its own that may subscribe but never publish;
- how it reads Kinesis with a role that may only read the stream;
- how Hopwake names the managed service where readings stop: the rule, not "somewhere in AWS".

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, real AWS IoT Core and Kinesis in eu-central-1, the devices, the function, the readings API and the dashboard on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run on AWS by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The AWS IoT Core pipeline and where Hopwake watches it
  accDescr: Devices publish to IoT Core over TLS; a rule writes readings to a Kinesis stream; a function reads the stream and stores them. The tap subscribes to IoT Core with a read-only certificate and reads Kinesis with a read-only role; the function marks what it stored with a hook.
  D[Devices<br/>dev-00000 … dev-00009] -->|MQTT over TLS| I[(AWS IoT Core<br/>plant/+/+/telemetry)]
  I --> R[IoT Core rule<br/>hopwake_telemetry]
  R --> K[(Kinesis<br/>hopwake-telemetry)]
  K --> F[function<br/>store]
  F --> DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> F & API & DSH
  T{{Hopwake tap}} -. subscribes, read-only certificate .-> I
  T -. reads, read-only role .-> K
```

The devices, the function, the readings API, the dashboard and Hopwake run on your machine; IoT Core, the rule and the stream are real.

## Before you begin

- An AWS account and the AWS CLI signed in with rights to create IoT Core rules, policies and certificates, IAM roles and a Kinesis stream. Everything is created in `eu-central-1` (`AWS_REGION` changes it), tagged `app=hopwake`, and deleted at the end.
- Docker with Compose, and the repository cloned; commands run from its root.

**What it creates:** a Kinesis stream with 2 provisioned shards, one IoT Core rule, two IAM roles (the rule's, which may write the stream, and a read-only one for the tap and the function), and two certificates with policies (the devices', which may publish, and the tap's, which may only subscribe and receive). A run of about 30 minutes costs a few cents, mostly the stream's shard hours.

## Run it

Create the cloud side:

```bash
scripts/cloud-aws.sh up
```

Start the devices and the function against it, and Hopwake beside them. Two minutes in, the script narrows the rule so `dev-00003`'s readings no longer reach the stream; the function drops `dev-00004`'s from the start of the fault. It ends with the shared checks:

```bash
scripts/cloud-aws.sh run
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the AWS pipeline: the route from IoT Core through the rule's stream to the function, and the devices that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/aws-fleet-dark.png">
  <img alt="Hopwake's fleet page for the AWS pipeline: the route from IoT Core through the rule's stream to the function, and the devices that need attention" src="img/aws-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | mqtt:plant/+/+/telemetry (`mqtt:plant/+/+/telemetry`) | tap | receive | 0 ms |
| 2 | kinesis:hopwake-telemetry (`kinesis:hopwake-telemetry`) | tap | receive | 340 ms |
| 3 | hook:store.stored (`hook:store.stored`) | hook in store | store | 23 ms |
| 4 | hook:api.served (`hook:api.served`) | hook in readings-api | serve | 1032 ms |
| 5 | hook:dashboard.served (`hook:dashboard.served`) | hook in dashboard | serve | 1032 ms |
<!-- /guide -->

These devices number their readings, so every hop works out the same journey ID from the device and its sequence number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `aws` |
| device | `dev-00001` |
| sequence number | `141` |
| **journey ID** | **`fcc12b22191bc1d7aacadc70aa18c0fb`** |
<!-- /guide -->

### 1. IoT Core's broker

The tap connects to IoT Core with its own certificate, whose policy lets it subscribe and receive and nothing else, and reads the device from the payload:

<!-- guide:rule hop=mqtt:plant/+/+/telemetry -->
```yaml
  - name: devices, at the IoT Core broker
    kind: mqtt
    match: plant/+/+/telemetry
    device_field: device_id
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:plant/+/+/telemetry -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 101.78,
  "seq": 141,
  "site": "site-01",
  "temp_c": 26.1,
  "ts": "2026-11-22T04:59:50.097580976Z",
  "vibration_mm_s": 1.466
}
```
<!-- /guide -->

### 2. The rule's Kinesis stream

The rule (`SELECT *, topic(3) AS thing FROM 'plant/+/+/telemetry'`) writes each reading to the stream with the device as the partition key. The tap reads every shard with the read-only role:

<!-- guide:rule hop=kinesis:hopwake-telemetry -->
```yaml
  - name: the rule's Kinesis stream
    kind: kinesis
    match: hopwake-telemetry
    device_from_key: true
    seq_field: seq
```
<!-- /guide -->

The rule adds the device name from the topic as `thing`:

<!-- guide:payload hop=kinesis:hopwake-telemetry -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 101.78,
  "seq": 141,
  "site": "site-01",
  "temp_c": 26.1,
  "thing": "dev-00001",
  "ts": "2026-11-22T04:59:50.097580976Z",
  "vibration_mm_s": 1.466
}
```
<!-- /guide -->

### 3. The function

The function reads the stream and marks each record it stored with Hopwake's Go hook, handing over the record it handled:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 101.78,
  "seq": 141,
  "site": "site-01",
  "temp_c": 26.1,
  "thing": "dev-00001",
  "ts": "2026-11-22T04:59:50.097580976Z",
  "vibration_mm_s": 1.466
}
```
<!-- /guide -->

### 4. Served by the readings API

The function also keeps each device's latest reading in a database. A small readings API in Go serves it to whoever asks, and marks each reading it serves with Hopwake's Go hook, the first time only. The payload is the reading as served:

<!-- guide:payload hop=hook:api.served -->
```json
{
  "data": {
    "device_id": "dev-00001",
    "pressure_kpa": 101.78,
    "seq": 141,
    "site": "site-01",
    "temp_c": 26.1,
    "thing": "dev-00001",
    "ts": "2026-11-22T04:59:50.097580976Z",
    "vibration_mm_s": 1.466
  },
  "device": "dev-00001",
  "seq": 141,
  "time": "2026-11-22T04:59:50.153378662Z"
}
```
<!-- /guide -->

### 5. Shown on a dashboard

A dashboard asks the API for a device's latest readings and shows one tile per reading. Its hook marks what it showed, with the tile as the payload: the reading's fields now sit under `values`. Viewers keep four devices' dashboards open, refreshed every 2 seconds.

Both hops are on demand: a reading nobody asks for is never served, and Hopwake never counts that as a stop. It shows these hops when they happen.

<!-- guide:payload hop=hook:dashboard.served -->
```json
{
  "device": "dev-00001",
  "time": "2026-11-22T04:59:50.153378662Z",
  "values": {
    "device_id": "dev-00001",
    "pressure_kpa": 101.78,
    "seq": 141,
    "site": "site-01",
    "temp_c": 26.1,
    "thing": "dev-00001",
    "ts": "2026-11-22T04:59:50.097580976Z",
    "vibration_mm_s": 1.466
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-00001 -->
> dev-00001: readings reach every hop, 1s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-00001: every reading reaches the function, through IoT Core and Kinesis" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/aws-device-dark.png">
  <img alt="The device page for dev-00001: every reading reaches the function, through IoT Core and Kinesis" src="img/aws-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the rule changes the fields

<!-- guide:mapping from=mqtt:plant/+/+/telemetry to=kinesis:hopwake-telemetry -->
From 29 paired readings of 2 watched devices:

| Field at `kinesis:hopwake-telemetry` | Proposed from `mqtt:plant/+/+/telemetry` | Kind |
| --- | --- | --- |
| `device_id` | `device_id` | equal |
| `pressure_kpa` | `pressure_kpa` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temp_c` | `temp_c` | equal |
| `thing` | `device_id` | equal |
| `ts` | `ts` | equal |
| `vibration_mm_s` | `vibration_mm_s` | equal |
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-00003` | stopped | dev-00003: readings stop at iot-rule. 70 readings since 04:57:21 UTC reached mqtt:plant/+/+/telemetry and never arrived at kinesis:hopwake-telemetry. |
| `dev-00004` | stopped | dev-00004: readings stop at store. 77 readings since 04:57:08 UTC reached kinesis:hopwake-telemetry and never arrived at hook:store.stored. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `dev-00003` | the rule's SQL is narrowed to `WHERE topic(3) <> 'dev-00003'`: its readings never reach the stream |
| `dev-00004` | the function drops its records |

Hopwake names the rule as the place readings stop for `dev-00003`. The broker received them, and the stream never did. That tells a team to look at the rule's SQL, not at the devices or the function.

<!-- guide:screenshot name=stopped alt="The device page for dev-00003: readings reach IoT Core and stop at the rule" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/aws-stopped-dark.png">
  <img alt="The device page for dev-00003: readings reach IoT Core and stop at the rule" src="img/aws-stopped-light.png" width="900">
</picture>
<!-- /guide -->

## Make it yours

1. Give the tap its own IoT Core certificate with a policy of `iot:Connect`, `iot:Subscribe` and `iot:Receive` on your topics, and nothing else.
2. Give it a role that may only `kinesis:DescribeStream`, `ListShards`, `GetShardIterator` and `GetRecords` on your streams.
3. Describe the route in a rules file: the broker topic, each stream (`kind: kinesis`), and a hook in each function whose work no tap can see (`docs/clouds.md`).

## Clean up

Delete everything the run created, and list anything left with the tag:

```bash
scripts/cloud-aws.sh down
```

## Next steps

- [Azure IoT Hub](azure.md): the same idea on Azure, reading the hub's built-in endpoint.
- [Managed clouds](../clouds.md): what Hopwake reads on AWS and Azure, and the rights it needs.
