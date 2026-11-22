# Follow a reading through Azure IoT Hub and Event Hubs

**Level:** intermediate · **Time:** about 30 minutes · **Cost:** about a dollar · **Scenario:** [`reference/azure`](../../reference/azure/), run by [`scripts/cloud-azure.sh`](../../scripts/cloud-azure.sh)

Ten devices send JSON readings to Azure IoT Hub over MQTT and TLS, each as its own device identity. A message route, `telemetry`, delivers each reading to an event hub of that name, and a function reads that event hub over its Kafka endpoint and stores what it gets.

IoT Hub is no broker a tap can subscribe to. It does keep everything it received in its **built-in endpoint**, readable like an event hub. In this guide we follow **one real reading** from that endpoint, through the route's event hub, to the function. Then we watch the route and the function each lose a device's readings.

**What you'll learn**

- how a tap reads what IoT Hub received from its built-in endpoint, with a policy that may read and nothing else, in a consumer group of its own;
- how it tells devices apart by the identity IoT Hub stamped on each message, not by anything the device wrote;
- how Hopwake names the hub's route as the place readings stop.

<!-- guide:captured -->
*Values captured from a run on 21 November 2026, Hopwake's own deployment on Azure: real IoT Hub and Event Hubs in germanywestcentral, the devices and the function on a VM beside them (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from Hopwake's own deployment on Azure, which runs this pipeline whenever it is started, by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

```mermaid
flowchart LR
  accTitle: The Azure IoT Hub pipeline and where Hopwake watches it
  accDescr: Devices send to IoT Hub over MQTT and TLS; the hub keeps every message in its built-in endpoint, and its telemetry route delivers them to an event hub; a function reads that event hub over Kafka and stores them. The tap reads the built-in endpoint over AMQP with a read-only policy and the event hub over Kafka with a listen-only rule; the function marks what it stored with a hook.
  D[Devices<br/>dev-00000 … dev-00009] -->|MQTT over TLS| H[(Azure IoT Hub)]
  H --> B[(built-in endpoint<br/>messages/events)]
  H --> R[route<br/>telemetry]
  R --> E[(Event Hubs<br/>telemetry)]
  E -->|Kafka endpoint| F[function<br/>store]
  T{{Hopwake tap}} -. AMQP, read-only policy .-> B
  T -. Kafka, listen-only rule .-> E
```

The devices, the function and Hopwake run on your machine; IoT Hub, its route and the event hub are real.

## Before you begin

- An Azure subscription and the Azure CLI signed in with rights to create a resource group and deploy into it. Everything is created in one resource group (`hopwake-sandbox`, `AZURE_GROUP` changes it) in `germanywestcentral` (`AZURE_LOCATION`), tagged `app=hopwake`, and deleted at the end.
- Docker with Compose, and the repository cloned; commands run from its root.

**What it creates:** an S1 IoT hub with two routes (`telemetry` to the event hub, and `builtin`, which keeps messages in the built-in endpoint), a read-only policy for the tap (`hopwake-read`, ServiceConnect only), a Standard Event Hubs namespace (Kafka needs Standard) with a send-only rule for the hub and a listen-only rule for the tap and the function, and ten device identities. The hub is billed by the day (about 0.83 US dollars) and the namespace by the hour (about 3 cents).

## Run it

Create the cloud side:

```bash
scripts/cloud-azure.sh up
```

Start the devices and the function against it, and Hopwake beside them. Two minutes in, the script narrows the `telemetry` route so `dev-00003`'s readings no longer reach the event hub; the function drops `dev-00004`'s from the start of the fault. It ends with the shared checks:

```bash
scripts/cloud-azure.sh run
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the Azure pipeline: the route from IoT Hub's built-in endpoint through the telemetry event hub to the function, and the devices that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/azure-fleet-dark.png">
  <img alt="Hopwake's fleet page for the Azure pipeline: the route from IoT Hub's built-in endpoint through the telemetry event hub to the function, and the devices that need attention" src="img/azure-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | eventhub:messages/events (`eventhub:messages/events`) | tap | receive | 1391 ms |
| 2 | kafka:telemetry (`kafka:telemetry`) | tap | receive | 0 ms |
| 3 | hook:store.stored (`hook:store.stored`) | hook in store | store | 0 ms |
<!-- /guide -->

The times are when Hopwake saw each hop, not when Azure handled the message. Here the tap's reader of the built-in endpoint saw this reading about a second after the route's event hub and the function did. Hopwake still puts the hops in the order of the route, because it ties them by journey ID, not by time.

These devices number their readings, so every hop works out the same journey ID from the device and its sequence number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `azure` |
| device | `dev-00001` |
| sequence number | `209` |
| **journey ID** | **`0691ea7ca63a802e5d955da45bb21894`** |
<!-- /guide -->

### 1. IoT Hub's built-in endpoint

The tap reads the built-in endpoint over AMQP with the `hopwake-read` policy, in a consumer group of its own, so it never takes messages from anyone else's reader. The device comes from the identity IoT Hub stamps on every message it accepted, `iothub-connection-device-id`, so a device cannot claim to be another:

<!-- guide:rule hop=eventhub:messages/events -->
```yaml
  - name: what IoT Hub received, from its built-in endpoint
    kind: eventhub
    match: messages/events
    device_header: iothub-connection-device-id
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=eventhub:messages/events -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 100.3,
  "seq": 209,
  "site": "site-01",
  "temp_c": 23.7,
  "ts": "2026-11-21T13:58:14.857185246Z",
  "vibration_mm_s": 1.014
}
```
<!-- /guide -->

### 2. The route's event hub

The `telemetry` route delivers each message to the event hub of that name. The tap reads it over the namespace's Kafka endpoint with the listen-only rule. IoT Hub's system properties arrive as Kafka headers, so the device comes from the same identity:

<!-- guide:rule hop=kafka:telemetry -->
```yaml
  - name: the event hub the telemetry route delivers to
    kind: kafka
    match: telemetry
    device_header: iothub-connection-device-id
    seq_field: seq
```
<!-- /guide -->

The route hands the body over unchanged:

<!-- guide:payload hop=kafka:telemetry -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 100.3,
  "seq": 209,
  "site": "site-01",
  "temp_c": 23.7,
  "ts": "2026-11-21T13:58:14.857185246Z",
  "vibration_mm_s": 1.014
}
```
<!-- /guide -->

### 3. The function

The function reads the event hub over Kafka and marks each record it stored with Hopwake's Go hook, handing over the record it handled:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 100.3,
  "seq": 209,
  "site": "site-01",
  "temp_c": 23.7,
  "ts": "2026-11-21T13:58:14.857185246Z",
  "vibration_mm_s": 1.014
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-00001 -->
> dev-00001: readings reach every hop, 2.3s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-00001: every reading reaches the function, through IoT Hub and Event Hubs" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/azure-device-dark.png">
  <img alt="The device page for dev-00001: every reading reaches the function, through IoT Hub and Event Hubs" src="img/azure-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the route changes the fields

<!-- guide:mapping from=eventhub:messages/events to=kafka:telemetry -->
From 137 paired readings of 1 watched device:

| Field at `kafka:telemetry` | Proposed from `eventhub:messages/events` | Kind |
| --- | --- | --- |
| `device_id` | `device_id` | equal |
| `pressure_kpa` | `pressure_kpa` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temp_c` | `temp_c` | equal |
| `ts` | `ts` | equal |
| `vibration_mm_s` | `vibration_mm_s` | equal |
<!-- /guide -->

## Break it

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-00003` | stopped | dev-00003: readings stop at iothub-route. 294 readings since 13:43:25 UTC reached eventhub:messages/events and never arrived at kafka:telemetry. |
| `dev-00004` | stopped | dev-00004: readings stop at store. 166 readings since 13:49:51 UTC reached kafka:telemetry and never arrived at hook:store.stored. |
<!-- /guide -->

| Device | What was planted |
| --- | --- |
| `dev-00003` | the `telemetry` route's condition becomes `$connectionDeviceId != 'dev-00003'`: the hub still receives its readings, but never delivers them to the event hub |
| `dev-00004` | the function drops its records |

Hopwake names the route as the place readings stop for `dev-00003`. The hub received them, and the event hub never did. That tells a team to look at the route's condition, not at the devices or the function.

<!-- guide:screenshot name=stopped alt="The device page for dev-00003: readings reach IoT Hub and stop at the telemetry route" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/azure-stopped-dark.png">
  <img alt="The device page for dev-00003: readings reach IoT Hub and stop at the telemetry route" src="img/azure-stopped-light.png" width="900">
</picture>
<!-- /guide -->

## Make it yours

1. Give the tap a shared access policy on the hub with **ServiceConnect** only, and a consumer group of its own on the built-in endpoint.
2. Give it a listen-only rule on each event hub your routes deliver to. A real namespace wants Kafka clients capped at Kafka 2.4 (`TAP_KAFKA_MAX_VERSION=2.4`).
3. Describe the route in a rules file: the built-in endpoint (`kind: eventhub`), each event hub (`kind: kafka`), and a hook in each function whose work no tap can see (`docs/clouds.md`).

## Clean up

Delete the resource group, and with it everything the run created:

```bash
scripts/cloud-azure.sh down
```

## Next steps

- [AWS IoT Core](aws.md): the same idea on AWS, reading IoT Core's broker and a Kinesis stream.
- [Managed clouds](../clouds.md): what Hopwake reads on AWS and Azure, and the rights it needs.
