# Follow a reading through Google Cloud Pub/Sub

**Level:** beginner · **Time:** about 15 minutes · **Scenario:** [`reference/pubsub`](../../reference/pubsub/), on Google’s Pub/Sub emulator or a real Google Cloud project (this guide’s values come from a real one)

A gateway publishes ten devices' readings to the Pub/Sub topic `telemetry`, with the device, its site and its model as message attributes. An ingest worker reads its subscription there, which is filtered to the device models it knows, and publishes each reading to `readings`. A store reads its subscription on `readings` and keeps each device's latest reading. A reading it cannot store is retried, then moved by Pub/Sub to the dead-letter topic `readings-dead`. A readings API serves what was stored, and a dashboard shows it.

In this guide we follow **one real reading** from the first topic to the dashboard, see how the tap reads topics through subscriptions of its own, and then look at two faults that are hard to see on Pub/Sub: a filter that quietly leaves a device out, and readings dead-lettered after five tries.

**What you'll learn**

- why the tap reads each topic through a subscription of its own, and what rights that takes;
- why a subscription filter can lose a device without any error, and how Hopwake shows it;
- how a dead-letter topic becomes a stop at the service that gave up.

<!-- guide:captured -->
*Values captured from a run on 23 November 2026, the Pub/Sub scenario on a real Google Cloud project; the devices, workers and Hopwake on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/pubsub-pipeline-dark.svg">
  <img alt="A gateway publishes to the topic telemetry; an ingest worker reads a filtered subscription there and publishes to the topic readings; a store reads its subscription there and keeps the latest reading; Pub/Sub moves what the store gives up on to readings-dead; a readings API and a dashboard serve it. The tap reads the three topics through subscriptions of its own; hooks mark the store, the API and the dashboard." src="img/pubsub-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

The emulator needs no Google Cloud account. Running the same pipeline on real Pub/Sub only changes where the tap connects and how it signs in ([Make it yours](#make-it-yours)): `scripts/cloud-gcp.sh up`, `run` and `down` do it on a project of yours, and on a real project the same checks pass and Hopwake says the same about both faults ([Managed clouds](../clouds.md#running-them-for-real)).

## Start the pipeline and Hopwake

`scripts/try.sh pubsub` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/pubsub/compose.yaml up -d --build
HOPWAKE_RULES=../reference/pubsub/rules.yaml HOPWAKE_FLEET=../reference/pubsub/fleet.txt \
HOPWAKE_NETWORK=hopwake-pubsub_default TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085 \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the Pub/Sub pipeline: ten devices and the two that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/pubsub-fleet-dark.png">
  <img alt="Hopwake's fleet page for the Pub/Sub pipeline: ten devices and the two that need attention" src="img/pubsub-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Telemetry topic (`pubsub:telemetry`) | tap | receive | 0 ms |
| 2 | Readings topic (`pubsub:readings`) | tap | receive | 64 ms |
| 3 | Store (`hook:store.stored`) | hook in store | store | 72 ms |
| 4 | Readings API (`hook:api.served`) | hook in readings-api | serve | 1801 ms |
| 5 | Dashboard (`hook:dashboard.served`) | hook in dashboard | serve | 1802 ms |
<!-- /guide -->

Each device counts its readings, and every worker passes the count on, so a reading is known by the device and that number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `pubsub` |
| device | `dev-01` |
| sequence number | `169` |
| **journey ID** | **`2676954bcec88d8d30d69361156be34a`** |
<!-- /guide -->

### 1. The telemetry topic

Pub/Sub hands each message to every subscription of its topic. The tap makes one of its own per topic, `hopwake-tap.telemetry`, with no filter, so it gets every message the topic got and takes nothing from the ingest worker's subscription. The device is a message attribute:

<!-- guide:rule hop=pubsub:telemetry -->
```yaml
  - name: readings the gateway published
    kind: pubsub
    match: telemetry
    device_header: device
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=pubsub:telemetry -->
```json
{
  "device": "dev-01",
  "humidity_percent": 53,
  "seq": 169,
  "site": "s1",
  "temperature_c": 18.58,
  "time": "2026-11-23T08:37:09.234315721Z"
}
```
<!-- /guide -->

### 2. The readings topic

The ingest worker publishes each reading it passes on to `readings`, with the device and site as attributes:

<!-- guide:rule hop=pubsub:readings -->
```yaml
  - name: readings the ingest worker published
    kind: pubsub
    match: readings
    device_header: device
    seq_field: seq
```
<!-- /guide -->

### 3. Kept by the store

The store reads its subscription on `readings`, keeps each device's latest reading in a database, and marks it stored with Hopwake's Go hook:

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "dev-01",
  "humidity_percent": 53,
  "seq": 169,
  "site": "s1",
  "temperature_c": 18.58,
  "time": "2026-11-23T08:37:09.234315721Z"
}
```
<!-- /guide -->

### 4. Served and shown

A readings API serves a device's latest readings to whoever asks, and a dashboard shows them; viewers keep four devices' dashboards open. Both hops are on demand, so Hopwake never counts a reading nobody asked for as a stop.

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 87ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/pubsub-device-dark.png">
  <img alt="The device page for dev-01: its readings reach every hop" src="img/pubsub-device-light.png" width="900">
</picture>
<!-- /guide -->

## How the ingest worker changes the fields

<!-- guide:mapping from=pubsub:telemetry to=pubsub:readings -->
From 102 paired readings of 2 watched devices:

| Field at `pubsub:readings` | Proposed from `pubsub:telemetry` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `humidity_percent` | `humidity_percent` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temperature_c` | `temperature_c` | equal |
| `time` | `time` | equal |
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `dev-06` | replaced by a new model, `HX-1`; the ingest worker's subscription takes only models starting with `TH-` |
| `dev-08` | reports a humidity of 140 %, a broken sensor; the store cannot store it, and after five deliveries Pub/Sub moves it to `readings-dead` |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-06` | stopped | dev-06: readings stop at ingest. 96 readings since 08:34:01 UTC reached pubsub:telemetry and never arrived at pubsub:readings. |
| `dev-08` | stopped | dev-08: the store rejected 87 readings since 08:34:03 UTC: Pub/Sub gave up after 5 deliveries to readings-store. 1 more never arrived at hook:store.stored. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-06: its readings reach the telemetry topic and never reach the readings topic" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/pubsub-stopped-dark.png">
  <img alt="The device page for dev-06: its readings reach the telemetry topic and never reach the readings topic" src="img/pubsub-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A filter that leaves a device out.** The ingest worker's subscription has the filter `hasPrefix(attributes.model, "TH-")`. Pub/Sub acknowledges the messages it filters out by itself, so nothing errors, nothing waits, and no metric of the worker changes. The tap's subscription has no filter, so it still sees `dev-06` on `telemetry`, and Hopwake says where its readings stop. The tap also logs the filter of any subscription it is given to read through, since a filter there would hide the same thing from it.

**Dead-lettered after five tries.** Pub/Sub retries a message the store does not acknowledge, and after the fifth delivery moves it to the subscription's dead-letter topic. The tap reads that topic as a source with the `dead-letter` role. Pub/Sub does not say why the store refused it, only how many times it tried and from which subscription, in attributes it adds; Hopwake gives that as the reason:

<!-- guide:rule hop=pubsub:readings-dead -->
```yaml
  - name: readings Pub/Sub dead-lettered from the store's subscription
    kind: pubsub
    match: readings-dead
    device_header: device
    seq_field: seq
    role: dead-letter
    rejects: hook:store.stored
```
<!-- /guide -->

## Make it yours

Add a `pubsub` source for each topic you want followed ([rules file](../rules.md#pubsub-sources)). Set `TAP_PUBSUB_PROJECT` to the topics' project, and give the tap credentials the usual Google Cloud way: a service account key in `GOOGLE_APPLICATION_CREDENTIALS`, or its workload's own identity. Either let the tap make its own subscriptions, with the four permissions in [tap](../tap.md), or make them for it and name each in the source's `subscription`, so it needs only `roles/pubsub.subscriber` on them.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/pubsub/compose.yaml down -v
```

## Next steps

- [NATS](nats.md): subjects for what was published, a stream for what it kept.
- [AWS IoT Core](aws.md) and [Azure IoT Hub](azure.md): the same on real clouds.
