# Roadmap and status

Hopwake is built in phases; each ends with a review of what was built and the architecture decisions it took ([architecture.md](architecture.md)).

Hopwake runs against its own reference scenarios and once on real AWS and Azure; it has not yet run against a production fleet.

| Phase | Goal | State |
| --- | --- | --- |
| 0. Validate | Reference pipeline with a simulated fleet, baseline with plain OpenTelemetry | Done |
| 1. Core journey | MQTT and Kafka taps, journey IDs, storage, a device journey view | Done |
| 2. Transforms and aggregates | Why a reading stopped, schemas and mappings, aggregates, readings followed to the portal | Done; the gate needs outside teams |
| 3. Real fleets, many formats | Protobuf sources named by a message-type header, routes per message type, readings followed across a change of device ID | Done for the first scenario |
| 4. Hooks in every language, a read-only tap | One hook contract in Go, Java (with a Spring Boot starter), Python, .NET, Rust, Node and C for devices; device marks over MQTT; a tap that needs only read rights | Built locally |
| 5. Device kinds, aggregates, registries | Device kinds and channels as configuration, devices behind a gateway, aggregated outputs judged against what their devices sent, a Confluent Schema Registry, one command for every check | Built locally |
| 6. Clouds, Sparkplug B, scale | AWS IoT Core with Kinesis and Azure IoT Hub with Event Hubs, also run once on each real cloud; Sparkplug B; one tap reading 20,000 Protobuf messages a second per side; mutual TLS; one resolver per payload format | Built locally; the real clouds run once |
| 7. Hopwake as a service | Sign-in through any OIDC provider, every credential scoped to one project, several projects in one Hopwake, deployed in Azure | Built; on Azure, started when in use |
| 8. Telling people | Alerts by webhook, Slack, Teams or e-mail; payload samples from every hook so services' fields can be mapped; access by Entra ID or Google Workspace group | Built; live on Azure |
| 9. Ready to publish | Guides that follow a real reading through every scenario, a README to open-source standards, an install bundle and a Helm chart, alert and mapping follow-ups | In progress |
| 10. Published, and wider | Publish everything at once; LoRaWAN through a network server, edge gateways that store and forward, readings written by Kafka Connect and Flink sinks; a first outside team | Planned |
