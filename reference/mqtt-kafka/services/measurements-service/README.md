# measurements-service (Java / Spring Boot)

The MQTT and Kafka pipeline's measurements service, written the way such services often are: Java 21, Spring Boot 3.5, a batch
`@KafkaListener`, Protobuf payloads. It does what `reference/measuresvc` does:

1. Takes measurements from `device.measurements` (message type from the `MessageType`
   header, serial from the record key, time from `measured_at`).
2. Keeps each device's latest readings in `latest_readings` (Postgres), by serial and message type.
3. Looks up the asset ID in the asset registry and, with one, sends the time-series record built by
   `record-map.yaml` (`SeriesPoint`, key = asset ID) to the map's topic. Without one
   the record is dropped and counted.
4. Every 10 s logs `N latest readings stored, N records written, N without an asset ID, N undecodable`.

Hopwake, through the Spring Boot starter:

- `hook:latest.stored` (op `store`) for every latest reading stored, teaching `assetId` when there is one.
- `hook:measurements-service.received` (op `receive`) for every measurement the listener took in,
  made by the starter (`hopwake.kafka.marks`) with this service's `KafkaReadingResolver`.

While someone watches a device in Hopwake (with `HOPWAKE_API` set), both marks carry a payload
sample, redacted by the hook: the decoded measurement at `received`, and at `latest.stored` the
row written, as `{"serial", "message_type", "measurement_time", "data"}`. Neither is built for
a device nobody watches.

The service name on the spans is `measurements-service`. Hooks are off unless
`HOPWAKE_OTLP_ENDPOINT` is set, as with the Go stand-in.

## Protobuf without generated classes

The image build runs `protoc --include_imports --descriptor_set_out` over `reference/mqtt-kafka/protos`
(file by file; a file that does not compile is left out) and bakes the set in as
`/app/protos.desc`. At start the service builds descriptors from it, decodes with
`DynamicMessage.parseFrom` (missing proto2 required fields fail), prints JSON with proto field names
and writes numbers as Go does, so `latest_readings.data` reads the same as with the Go stand-in.
The record is parsed from JSON into the record type. Only JSON numbers are scaled; int64 values,
which come out as strings, are kept as they are.

## Configuration

| Variable | Default | |
|---|---|---|
| `SVC_KAFKA` | `localhost:9092` | bootstrap servers |
| `SVC_TOPICS` | `device.measurements` | comma-separated |
| `SVC_GROUP` | `measurements-service` | consumer group |
| `SVC_DB` | `postgres://localhost:5432/latest` | `postgres://user:password@host:port/db[?params]` |
| `SVC_PROTOS` | `/app/protos.desc` | descriptor set of the measurement types |
| `SVC_RECORD_PROTOS` | `SVC_PROTOS` | descriptor set of the record type |
| `SVC_RECORD_MAP` | `/etc/svc/record-map.yaml` | |
| `SVC_MASTER` | `/etc/svc/assets.csv` | `serial,assetId` per line |
| `SVC_TYPE_HEADER` | `MessageType` | |
| `SVC_TIME_FIELDS` | `measured_at` | tried in order; the first present decides |
| `HOPWAKE_*` | | tenant, endpoint, API and time precision, as for every hook |

In `compose.yaml` the service needs no `command`:

```yaml
  measurements-service:
    build: {context: ../.., dockerfile: reference/mqtt-kafka/services/measurements-service/Dockerfile}
    restart: on-failure
    environment:
      <<: *hooks
      SVC_KAFKA: kafka:29092
      SVC_TOPICS: device.measurements
      SVC_GROUP: measurements-service
      SVC_DB: postgres://series:series@stores:5432/series
      SVC_RECORD_MAP: /etc/svc/record-map.yaml
      SVC_MASTER: /etc/svc/assets.csv
    volumes:
      - ./record-map.yaml:/etc/svc/record-map.yaml:ro
      - ./assets.csv:/etc/svc/assets.csv:ro
    depends_on:
      stores: {condition: service_healthy}
      kafka-topics: {condition: service_completed_successfully}
```

The `received` hop must be a hook source in `rules.yaml`, for example
`{name: measurements the measurements service took in, kind: hook, match: measurements-service.received}`.

## Building and testing

```bash
# from the repo root
docker build -f reference/mqtt-kafka/services/measurements-service/Dockerfile -t hopwake-measurements-service-java .
```

The build runs the tests against the baked descriptor set. To run them locally, put a descriptor
set at `target/protos.desc` (or pass `-Dprotos.desc=...`) and the hook in the local repository:

```bash
mvn -f pkg/hook/java/pom.xml -DskipTests install          # from the repo root
cd reference/mqtt-kafka/services/measurements-service
protoc -I ../../protos --include_imports --descriptor_set_out=target/protos.desc ../../protos/*.proto
mvn -q test
```

Without a descriptor set the tests are skipped. `go-decoder.properties` holds what the Go
stand-in's decoder gives for the test payloads; the tests check this service gives the same JSON
and the same record.
