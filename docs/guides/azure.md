# Follow a reading through Azure IoT Hub and Event Hubs

**Level:** intermediate · **Time:** about 30 minutes · **Cost:** about a dollar · **Scenario:** [`reference/azure`](../../reference/azure/), run by [`scripts/cloud-azure.sh`](../../scripts/cloud-azure.sh)

Ten devices send JSON readings to Azure IoT Hub over MQTT and TLS, each as its own device identity. A message route, `telemetry`, delivers each reading to an event hub of that name, and a function reads that event hub over its Kafka endpoint and stores what it gets. A readings API serves what was stored, and a dashboard shows it.

IoT Hub is no broker a tap can subscribe to. It does keep everything it received in its **built-in endpoint**, readable like an event hub. In this guide we follow **one real reading** from that endpoint, through the route's event hub, to the function. Then we watch the route and the function each lose a device's readings.

**What you'll learn**

- how a tap reads what IoT Hub received from its built-in endpoint, with a policy that may read and nothing else, in a consumer group of its own;
- how it tells devices apart by the identity IoT Hub stamped on each message, not by anything the device wrote;
- how Hopwake names the hub's route as the place readings stop.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, real Azure IoT Hub and Event Hubs in germanywestcentral, the devices, the function, the readings API and the dashboard on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run on Azure by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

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
  F --> DB[(readings-db)]
  DB --> API[readings API]
  API --> DSH[dashboard]
  DSH --> V([viewers])
  HK{{Hopwake hooks}} -. mark .-> F & API & DSH
  T{{Hopwake tap}} -. AMQP, read-only policy .-> B
  T -. Kafka, listen-only rule .-> E
```

The devices, the function, the readings API, the dashboard and Hopwake run on your machine; IoT Hub, its route and the event hub are real.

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
| 1 | eventhub:messages/events (`eventhub:messages/events`) | tap | receive | 2132 ms |
| 2 | kafka:telemetry (`kafka:telemetry`) | tap | receive | 0 ms |
| 3 | hook:store.stored (`hook:store.stored`) | hook in store | store | 0 ms |
| 4 | hook:api.served (`hook:api.served`) | hook in readings-api | serve | 1048 ms |
| 5 | hook:dashboard.served (`hook:dashboard.served`) | hook in dashboard | serve | 1048 ms |
<!-- /guide -->

The times are when Hopwake saw each hop, not when Azure handled the message. Here the tap's reader of the built-in endpoint saw this reading about two seconds after the route's event hub and the function did. Hopwake still puts the hops in the order of the route, because it ties them by journey ID, not by time.

These devices number their readings, so every hop works out the same journey ID from the device and its sequence number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `azure` |
| device | `dev-00001` |
| sequence number | `111` |
| **journey ID** | **`779b335081465fed85f424b3c3a28d24`** |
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
  "pressure_kpa": 99.75,
  "seq": 111,
  "site": "site-01",
  "temp_c": 23.56,
  "ts": "2026-11-22T05:17:35.947447415Z",
  "vibration_mm_s": 1.855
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
  "pressure_kpa": 99.75,
  "seq": 111,
  "site": "site-01",
  "temp_c": 23.56,
  "ts": "2026-11-22T05:17:35.947447415Z",
  "vibration_mm_s": 1.855
}
```
<!-- /guide -->

### 3. The function

The function reads the event hub over Kafka and marks each record it stored with Hopwake's Go hook, handing over the record it handled:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device_id": "dev-00001",
  "pressure_kpa": 99.75,
  "seq": 111,
  "site": "site-01",
  "temp_c": 23.56,
  "ts": "2026-11-22T05:17:35.947447415Z",
  "vibration_mm_s": 1.855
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
    "pressure_kpa": 99.75,
    "seq": 111,
    "site": "site-01",
    "temp_c": 23.56,
    "ts": "2026-11-22T05:17:35.947447415Z",
    "vibration_mm_s": 1.855
  },
  "device": "dev-00001",
  "seq": 111,
  "time": "2026-11-22T05:17:36.128018762Z"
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
  "time": "2026-11-22T05:17:36.128018762Z",
  "values": {
    "device_id": "dev-00001",
    "pressure_kpa": 99.75,
    "seq": 111,
    "site": "site-01",
    "temp_c": 23.56,
    "ts": "2026-11-22T05:17:35.947447415Z",
    "vibration_mm_s": 1.855
  }
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-00001 -->
> dev-00001: readings reach every hop, 2s from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-00001: every reading reaches the function, through IoT Hub and Event Hubs" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/azure-device-dark.png">
  <img alt="The device page for dev-00001: every reading reaches the function, through IoT Hub and Event Hubs" src="img/azure-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the route changes the fields

<!-- guide:mapping from=eventhub:messages/events to=kafka:telemetry -->
From 26 paired readings of 2 watched devices:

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
| `dev-00003` | stopped | dev-00003: readings stop at iothub-route. 64 readings since 05:14:23 UTC reached eventhub:messages/events and never arrived at kafka:telemetry. |
| `dev-00004` | stopped | dev-00004: readings stop at store. 71 readings since 05:14:03 UTC reached kafka:telemetry and never arrived at hook:store.stored. |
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
