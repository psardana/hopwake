# Changelog

All notable changes to Hopwake. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); Hopwake has no releases yet, so everything is under *Unreleased*.

## Unreleased

### Added

- BigQuery store sources (`driver: bigquery`): the tap asks BigQuery, read-only, which rows arrived, by a column BigQuery fills itself. A Pub/Sub, Dataflow and BigQuery scenario (`reference/dataflow`), with an Apache Beam job that marks what it parsed with the Java hook and dead-letters what BigQuery refuses with BigQuery's reason, runs on emulators (`scripts/try.sh dataflow`) and on a real project with Hopwake on GKE Autopilot (`scripts/cloud-gcp-dataflow.sh`). The Helm chart gives the tap a Kubernetes service account for a cloud identity of its own (`tap.serviceAccount`) and takes annotations on the collector's service, for an internal load balancer. `scripts/cloud-gcp.sh capture` captures the Pub/Sub guide on a real project.
- A round of verdicts judges devices on every core, reads payload shapes once and beside the sightings, and reads groups beside them too: at 10 million sensors on 8 cores a round takes 10 to 15 s instead of 31 to 38, at 1.5 million on a laptop 1.7 s instead of 4.5.
- `scripts/cloud-gcp.sh` runs the Pub/Sub pipeline once on a real Google Cloud project, the tap signed in by impersonation with no key; the shared checks pass there as on the emulator.
- Readings a hop took in but the tap could not number, such as a sequence field holding an object after a gateway changed its encoding, are recorded beside the hop with why; the verdict and the fleet page say they arrive there but cannot be numbered, instead of looking like readings the hop never had.
- `HOPWAKE_SLOW_ROUND` sets how long a round of verdicts may take before the journey service logs each of its steps (10 s); `scripts/scale-test.sh` logs every round's steps.
- A route step can say `takes`, how much longer readings take to reach it, as at a store that takes them in in batches; a route through a store source is judged after the store's own `every` and `lag` as well.
- `scripts/stores-azure.sh` runs the stores pipeline against a real Azure Data Explorer that takes readings from Event Hubs through its own data connection; the stores scenario can use a Data Explorer emulator on another machine (`EXPLORER_URL`), since it runs on x86-64 only.
- The Helm chart carries store connection strings, the OPC UA password and certificate (`tap.opcua.certSecret`), and files beside the rules in folders (`config.files`, such as `profiles/sensor.yaml`).
- [Sizing](docs/sizing.md): what grows with a fleet, measured at 1.5 and 10 million sensors, and when to sample.
- The fleet file can give each device its groups (`dev-0001 plant=P-0142`), so a device that never reported counts in its plant; a group only the fleet file names needs no rule.
- OPC UA sources can sign, or sign and encrypt (`security`, `policy`), with the tap's application certificate from `TAP_OPCUA_CERT` and `TAP_OPCUA_KEY`, or one made for each run. The OPC UA scenario runs encrypted.
- The fleet page says what recording costs once a fleet is large: the store's disk per day and at full retention, and what sampling one reading in 10 or 50 would need (`GET /api/storage`). Hopwake suggests sampling and never turns it on by itself. Taps report their sampling with their health.
- Groups of devices, such as plants: `groups` reads a device's plant or site from its topic or payload; the fleet page shows the fleet by group; a group whose devices fail together gets one verdict and one alert; silences can name a group (`plant:P-0142`). A scenario with twelve plants and a guide show it.
- Store sources: the tap asks a store that takes readings by itself, read-only and by arrival time, which readings arrived: Postgres, SQL Server and Azure Data Explorer. A scenario with a warehouse and Data Explorer on Microsoft's emulator, and a guide, show it.
- OPC UA sources: the tap subscribes to controllers' OPC UA servers, read-only, as a user that may browse, read and subscribe. A scenario with two simulated controllers behind a gateway, and a guide, show it.
- `scripts/check-beside.sh` checks that the tap does not change how a pipeline behaves: a probe publishes like the pipeline's own publishers, with the tap running and stopped, and compares how long publishes take and how they end.
- `scripts/scale-test.sh` and `scripts/scale-azure.sh` measure Hopwake at fleet scale: millions of distinct devices, the tap, ClickHouse's disk per day and one round of verdicts.
- The Helm chart gives each sender a token of its own (`collector.senders`), names the tap's JetStream consumer and Pub/Sub subscriptions per release, and takes NATS, RabbitMQ and Pub/Sub settings.

- HTTP and CoAP ingest: hooks in every language mark `receive`, `route` and `drop` with a reason, so a service that devices post readings to says what it took in and what it refused, and why (a 401, a CoAP 4.13). A scenario with devices over HTTP and CoAP, the shared checks and a guide show it.
- Google Cloud Pub/Sub: the tap reads topics through subscriptions of its own (or ones made for it), so it sees what a subscription filter leaves out; a dead-letter topic is a dead-letter source, its reason told from how often Pub/Sub tried. A scenario on Google's emulator, the shared checks and a guide show it.
- NATS: the tap reads core subjects, and JetStream streams through a consumer of its own whose rights name only it; it never subscribes where JetStream publishers wait for an answer, since that would slow their errors. A scenario with a queue group, a stream and a worker that marks what it could not publish, the shared checks and a guide show it.
- `scripts/try.sh` stops with Hopwake's own error when Hopwake does not start, instead of waiting.
- RabbitMQ: the tap reads exchanges through an exclusive queue of its own, bound with each source's `binding`, needing rights only on queues named `hopwake.*` and read on the exchanges; a refusal exchange with a reason header is a dead-letter source. A scenario, shared checks and a guide show it.
- A consumer group's commits can be checked against the sink's store (`verify`, Postgres for now) before Hopwake believes them; the tap follows a group only as far as it has read, and records it keeps for group hops are a setting (`TAP_GROUP_KEEP`) whose overflow counts as the tap's own misses, never as the sink's losses.
- `scripts/try.sh <pipeline>` starts any of the reference pipelines on your machine with its faults planted, and Hopwake beside it, and prints what Hopwake finds; the README's quickstart offers all of them, from JSON over MQTT 3.1.1 to LoRaWAN and Kafka Connect.
- Every guide's pipeline is drawn in one style, light and dark, with its hops numbered as in the guide, what sees each hop, and where each fault is planted; How it works and the README's picture now show gateways, network servers and sinks.
- Consumer groups as hops: a `group` source follows a sink where no hook fits, such as a Kafka Connect connector or a Flink job, by its committed offsets, read-only, and a Connect dead-letter topic names the readings a sink refused, with Connect's reason. A scenario and a guide show it with the JDBC and S3 sinks and a Flink job.
- Hops that hold readings: a route step with `holds`, such as an edge gateway that stores and forwards, makes readings waiting there **held** rather than stopped, counts those that went on after waiting as late and those that never did as lost. Device marks can say a reading was dropped, and why. A scenario and a guide show it with two gateways off the air.
- LoRaWAN: the tap reads a gateway bridge's frames (`format: lorawan`) without the keys to their payload, and learns which network address belongs to which sensor from the network server's own events (`teach_alias`), so a reading is followed from the gateways through ChirpStack to the application. A scenario and a guide show it, with a sensor whose frames the network server refuses.
- A new project's page walks you to its first reading: each source in the rules with whether a tap reports from it, then the first reading, then watching a device and the hooks still needed.
- The Schema Registry, Sparkplug B, AWS and Azure scenarios and their guides follow a reading past the store, to a readings API and a dashboard whose hooks mark what they serve.
- A walkthrough from a first look to Hopwake watching your own pipeline, and a release checklist with `scripts/publish-day.sh`, which checks everything is ready to publish and then publishes step by step.
- The Azure deployment starts and stops with one script, and a deploy made while it is stopped starts it and stops it again.
- Guides that follow one real reading through every hop of each published scenario, with values and screenshots captured from a real run (`cmd/guidedoc`, `scripts/guide-capture.sh`) and checked in CI.
- Tests of the journey service's queries against a real ClickHouse.
- The lists taps and hooks poll are cached for 2 seconds per project.
- Payload samples from every hook for watched devices, so the mapping page proposes how services change the fields.
- Access by group from Entra ID and Google Workspace.
- Alerts when a device stops, by webhook, Slack, Teams or e-mail.
- Sign-in through any OpenID Connect provider, credentials scoped to one project, several projects in one journey service; a deployment in Azure.
- Managed clouds followed from what they deliver: AWS IoT Core with Kinesis, Azure IoT Hub's built-in endpoint.
- Sparkplug B, Protobuf and Avro sources, schema registries, device kinds and channels as configuration, aggregated outputs judged against what their devices sent.
- Hooks in Go, Java (with a Spring Boot starter), Python, .NET, Rust, Node and C for devices, all held to one contract.
- Passive MQTT and Kafka taps, derived journey IDs, verdicts per device, and the journey view.

### Changed

- `scripts/size-store.sh` and `scripts/scale-test.sh` refuse to remove a Hopwake stack they did not start, unless `REPLACE=1`.
- The fleet page keeps a name of several words, such as Data Explorer, capitalised mid-sentence.
- The journey service keeps the fleet's sightings between rounds, in compact form, and each round reads only what ClickHouse took in since the last; a fleet larger than 20,000 devices (`HOPWAKE_FLEET_LIST_MAX`) is judged without listing its healthy devices, which are counted, also by group. The alerter and the fleet page share one copy.
- A consumer group followed as a hop costs a constant amount of work per record however many are kept: one tap now keeps up at 20,000 readings a second on each side while following a sink's group, where it fell 18 seconds behind.
- `scripts/qa-tap.sh` stops its rig at the end (`QA_KEEP=1` keeps it), and the run scripts read themselves whole before running, so editing one during a run no longer breaks it.

### Fixed

- The journey view of a reading no longer mixes in older readings that share its journey ID, as when a device counts again from the start after a restart: it shows the reading picked, and says when the others were.
- Ending a silence in the same millisecond it was set now ends it.
- A silent channel whose last reading is older than the view's window now names when that reading was, instead of "since its last one".
