# Walkthrough: from "what is this" to your own first verdict

This page takes you from never having seen Hopwake to Hopwake watching your own pipeline. It takes about an hour: twenty minutes with the reference pipeline, the rest with yours. Each step links to the page that goes deeper.

## 1. The question Hopwake answers

A device's reading crosses a broker, a bridge, Kafka and services before it reaches an app. When it does not arrive, someone asks: *where did it stop, and why?* Hopwake answers that per device, without changing the pipeline:

> SN00000043: readings stop at measurements-service. They could not be read at kafka:device.measurements: decode Measurement: required field counters not set.

## 2. Five words you will see

| Word | What it means |
| --- | --- |
| **Hop** | A place a reading passes: a broker topic, a Kafka topic, a row a service stored, a response it served. |
| **Route** | The hops a reading should reach, in order, as you declare them in a [rules file](rules.md). |
| **Journey ID** | The ID every hop works out on its own for the same reading, from the device and its sequence number or time. Nothing is added to your messages. |
| **Tap and hook** | A **tap** reads MQTT and Kafka from the side, with read-only rights. A **hook** is a few lines in a service that mark a hop no tap can see. |
| **Verdict** | What Hopwake says about a device: **ok** (readings reach every hop), **stopped** (they stop part-way, at a named hop), **silent** (nothing at any hop), **held** (waiting at a hop that keeps readings, such as an edge gateway), or **unknown** (never seen). It is **unsure** while a tap was not watching. |

## 3. See it on the reference pipeline (20 minutes)

Run `scripts/try.sh mqtt-kafka` ([the quickstart](../README.md#quickstart)): fifty devices report over MQTT 5 to a bridge, Kafka and services in five languages, with seven faults planted on purpose. `scripts/try.sh` with no name lists the other pipelines, from JSON over MQTT 3.1.1 to LoRaWAN and Kafka Connect. Sign in at <http://localhost:8090> as `owner@hopwake.test`, password `hopwake-owner`.

**The fleet page** lists the devices that need attention first, each with where its readings stop and why. The bar at the top says whether Hopwake sees every hop, so a gap in its own view is never mistaken for a loss in yours.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="guides/img/mqtt-kafka-fleet-dark.png">
  <img alt="The fleet page: devices that need attention first, each with the hop where its readings stop and the reason" src="guides/img/mqtt-kafka-fleet-light.png" width="900">
</picture>

**A device page** draws one device's readings hop by hop. Open `SN00000043`: its new firmware leaves out a required field, so its readings stop being readable at the measurements topic, and the page says so, with what changed in the payload.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="guides/img/mqtt-kafka-stopped-dark.png">
  <img alt="The device page for a device whose readings cannot be read at the measurements topic, with the reason" src="guides/img/mqtt-kafka-stopped-light.png" width="900">
</picture>

**Watch a device** (the *Watch for 1 hour* button, for people with the watcher role). For that hour every tap and hook sends what it holds of each reading, redacted, and the device page shows the payload at every hop. Pick a reading to see them.

**The mappings page** pairs the copies of each watched reading on every edge and proposes how each service changes the fields: equal, scaled (`battery_charge_kwh = battery_charge_wh * 0.001`), new or dropped. Confirm a mapping in the rules file, and a watched device whose values break it becomes an alert of its own.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="guides/img/mqtt-kafka-mappings-dark.png">
  <img alt="The mappings page: for each edge of the route, the fields after a service and how they follow from the hop before" src="guides/img/mqtt-kafka-mappings-light.png" width="900">
</picture>

**Alerts** went to a stand-in webhook in this scenario: one message per cause, after a grace period, and a resolve when the device is back. [Alerts](alerts.md) covers Slack, Teams, e-mail and silences.

Then follow one reading through all ten hops in the [MQTT and Kafka guide](guides/mqtt-kafka.md). The other guides show the same on [Sparkplug B](guides/sparkplug.md), [LoRaWAN](guides/lorawan.md), [edge gateways that store and forward](guides/edge.md), [Kafka Connect and Flink sinks](guides/sinks.md), [RabbitMQ](guides/rabbitmq.md), a [Schema Registry](guides/registry.md), [AWS IoT Core](guides/aws.md) and [Azure IoT Hub](guides/azure.md).

## 4. Point it at your own pipeline (about 40 minutes)

1. **Install it beside your pipeline.** The [install bundle](../deploy/bundle/README.md) runs Hopwake with Docker Compose from published images; the [Helm chart](../deploy/helm/hopwake/) does the same on Kubernetes. You need read-only credentials for your broker and Kafka, and an OpenID Connect provider for sign-in.
2. **Describe one route.** Start small: the broker topic devices publish to and the first Kafka topic after it. In `rules.yaml`, a source per topic says where the device ID and the sequence number (or time) are, and the route lists the two hops ([rules file](rules.md), [tap](tap.md)). Protobuf, Avro, Sparkplug B, LoRaWAN, Kinesis and Event Hubs each have a section there.
3. **List the devices that should report** in `fleet.txt`, so a device that never sends shows as unknown instead of not at all.
4. **Look at the fleet page.** Until the first reading arrives, it shows three first steps: each source in your rules with whether a tap reports from it, then the first reading, then watching a device. Within a few minutes each device has a verdict over your two hops. If every device is *unknown*, the tap cannot read the topics or find the device ID: the tap's own health on the fleet page says which.
5. **Add the next hops.** More Kafka topics need only more rules. A service that stores or serves readings needs a [hook](hooks.md) in its own language: a few lines, and it never blocks or fails the service.
6. **Tell your team.** Add an [alert](alerts.md) destination in the rules file, and give people roles in the [access file](access.md).

## Where to go next

- [Architecture](architecture.md): how the tap, hooks, collector, ClickHouse and journey service fit together.
- [Compared with plain OpenTelemetry](baseline-opentelemetry.md): what tracing alone cannot answer per device.
- [HTTP API](api.md): everything the pages show, for your own tools.
