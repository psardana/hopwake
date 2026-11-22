# See a whole plant fail at once, and get one alert for it

**Level:** beginner · **Time:** about 15 minutes · **Scenario:** [`reference/plants`](../../reference/plants/)

Twelve plants of 40 sensors each publish their readings over MQTT, each on a topic that names its plant: `plants/P-07/sensors/dev-0241/telemetry`. A store keeps each sensor's latest reading. Sometimes a whole plant goes quiet at once: a gateway, a network link, a power cut. Then a team does not want 40 sensor names; it wants to hear "plant P-07 is silent".

In this guide we follow **one real reading** from a sensor to the store, tell Hopwake where a reading names its plant, and then cut one plant's link while three sensors of another plant go quiet on their own.

**What you'll learn**

- how a `groups` setting reads a device's plant, site or building from its topic or payload;
- when a group gets a verdict of its own, and what the fleet page shows by plant;
- how a plant's sensors become one alert, and how to silence a plant for a planned shutdown.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the plants scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plants-pipeline-dark.svg">
  <img alt="Twelve plants of 40 sensors publish over MQTT on topics that name their plant; a store keeps each sensor's latest reading. The tap reads the broker; a hook marks the store." src="img/plants-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`scripts/try.sh plants` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/plants/compose.yaml up -d --build
HOPWAKE_RULES=../reference/plants/rules.yaml HOPWAKE_FLEET=../reference/plants/fleet.txt \
HOPWAKE_NETWORK=hopwake-plants_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the plants: the pipeline, a table by plant with P-07 silent as a whole, and the problems" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/plants-fleet-dark.png">
  <img alt="Hopwake's fleet page for the plants: the pipeline, a table by plant with P-07 silent as a whole, and the problems" src="img/plants-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Plant gateways (`mqtt:plants/+/sensors/+/telemetry`) | tap | receive | 0 ms |
| 2 | Store (`hook:store.stored`) | hook in store | store | 8 ms |
<!-- /guide -->

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `plants` |
| device | `dev-0001` |
| sequence number | `76` |
| **journey ID** | **`f37eab2fb21e92ee2eb2895864068cd0`** |
<!-- /guide -->

### 1. The plant's gateway

Each sensor's readings arrive on a topic that names its plant and the sensor:

<!-- guide:rule hop=mqtt:plants/+/sensors/+/telemetry -->
```yaml
  - name: readings the plants' gateways forward
    kind: mqtt
    match: plants/+/sensors/+/telemetry
    device_from_topic: plants/+/sensors/{device}/telemetry
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:plants/+/sensors/+/telemetry -->
```json
{
  "device": "dev-0001",
  "seq": 76,
  "temperature_c": 23.29,
  "time": "2026-11-22T18:21:05.407592539Z"
}
```
<!-- /guide -->

### 2. Kept by the store

<!-- guide:payload hop=hook:store.stored -->
```json
{
  "device": "dev-0001",
  "seq": 76,
  "temperature_c": 23.29,
  "time": "2026-11-22T18:21:05.407592539Z"
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-0001 -->
> dev-0001: readings reach every hop, 9ms from first to last.
<!-- /guide -->

## Tell Hopwake where the plant is

The plant is a label beside the device, never part of the journey ID: the sensor stays the device. The tap reads it from each reading's topic, and the journey service keeps the plant each sensor was last seen in:

```yaml
groups:
  - name: plant
    from_topic: plants/{group}/sensors/+/telemetry
    alert_when: {share: 0.8, min_devices: 10, within: 5m}
```

A plant fails together when at least 80% of its sensors, and at least 10 of them, stop at the same place or go silent, all starting within five minutes of each other. Then the plant gets a verdict of its own, and its sensors one alert. A payload field works too: `field: plant_id` instead of `from_topic`.

## Break it

| What was planted | |
| --- | --- |
| `P-07` | the plant's link is cut: all 40 sensors go quiet together |
| `dev-0081`, `dev-0082`, `dev-0083` | three sensors of `P-03` go quiet on their own |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-0081` | silent | dev-0081: no readings on this channel since 18:16:40 UTC. |
| `dev-0082` | silent | dev-0082: no readings on this channel since 18:16:40 UTC. |
| `dev-0083` | silent | dev-0083: no readings on this channel since 18:16:40 UTC. |
| plant `P-07`, 40 of its 40 devices | silent | plant P-07 is silent: 40 of its 40 devices since 18:16:40 UTC; nothing of theirs arrives at any hop. |
<!-- /guide -->

What the team's webhook received, once each stop had lasted two minutes: one message for the plant, and one for the three sensors that went quiet on their own.

<!-- guide:alerts -->
| Event | Devices | Where readings stop | Reason |
| --- | --- | --- | --- |
| stopped | `dev-0081`, `dev-0082`, `dev-0083` | silent |  |
| stopped | plant P-07: 40 of its 40 devices | silent |  |
<!-- /guide -->

The fleet page shows the plants with trouble in a table of their own: P-07 with its one sentence, and P-03 with three silent sensors but no plant-wide event.

**A planned shutdown.** A silence can name a plant: `plant:P-07`, or `plant:P-0*` for several. It keeps the plant's alerts quiet for as long as it lasts, without listing its sensors ([alerts](../alerts.md)).

## Make it yours

Add a `groups` entry for whatever your devices belong to: a plant, a site, a building, a depot, a customer ([rules file](../rules.md#groups)). Read it from the topic if the topic names it, or from a payload field. Choose `alert_when` for your sizes: a small site of five devices needs a `min_devices` of five or less.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/plants/compose.yaml down -v
```

## Next steps

- [Edge store-and-forward](edge.md): gateways that keep readings while they cannot send.
- [MQTT and Kafka](mqtt-kafka.md): alerts in more shapes.
