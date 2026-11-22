# Follow a reading into Kafka Connect and Flink sinks

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/sinks`](../../reference/sinks/)

Ten devices' readings arrive on a Kafka topic as JSON, in the envelope Kafka Connect's JSON converter reads: a schema beside the payload. Three sinks take them away. Kafka Connect's JDBC sink writes them to Postgres, its S3 sink writes them as files to object storage (SeaweedFS, an S3-compatible store), and a Flink SQL job turns them into minute averages per device.

None of these runs your code, so there is no place for a Hopwake hook. In this guide we follow **one real reading** into a sink without touching it, see why each sink is a channel of its own, and then send a reading the sinks cannot take, to see Hopwake name which sink refused it and why, in Kafka Connect's own words.

**What you'll learn**

- how a consumer group becomes a hop: a reading reached a sink when the sink's committed offset passed it;
- why each sink is a channel of its own;
- how a Connect sink's dead-letter topic tells Hopwake which readings it refused, with the reason.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the sinks scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sinks-pipeline-dark.svg">
  <img alt="Services write readings to a Kafka topic. Kafka Connect's JDBC sink writes them to Postgres and its S3 sink to object storage, each with a dead-letter topic for readings it cannot convert; a Flink job writes minute averages to another topic. The tap reads the readings topic and the dead-letter topics, and the three sinks' committed offsets." src="img/sinks-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 4 GB of free memory: Kafka Connect and Flink are Java services.
- The repository cloned; commands run from its root. The first start downloads the two Connect sinks and Flink's Kafka connector.

## Start the pipeline and Hopwake

`scripts/try.sh sinks` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/sinks/compose.yaml up -d --build
HOPWAKE_RULES=../reference/sinks/rules.yaml HOPWAKE_FLEET=../reference/sinks/fleet.txt \
HOPWAKE_NETWORK=hopwake-sinks_default \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The fault starts two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the sink pipeline: three channels, one per sink, and the device two sinks refuse" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sinks-fleet-dark.png">
  <img alt="Hopwake's fleet page for the sink pipeline: three channels, one per sink, and the device two sinks refuse" src="img/sinks-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Readings topic (`kafka:readings`) | tap | receive | 0 ms |
| 2 | Postgres (`group:connect-jdbc-sink`) | tap | receive | 713 ms |
<!-- /guide -->

Each device counts its readings, so a reading is known by the device and that number:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `sinks` |
| device | `dev-01` |
| sequence number | `139` |
| **journey ID** | **`d841552e81b6c12fd05e574804e6975c`** |
<!-- /guide -->

### 1. The readings topic

The tap reads the topic like any other reader, with read rights only:

<!-- guide:rule hop=kafka:readings -->
```yaml
  - name: readings the services wrote
    kind: kafka
    match: readings
    device_field: payload.device
    seq_field: payload.seq
    as_type: reading
```
<!-- /guide -->

<!-- guide:payload hop=kafka:readings -->
```json
{
  "payload": {
    "device": "dev-01",
    "humidity_percent": 49,
    "seq": 139,
    "temperature_c": 16.01,
    "time": "2026-11-22T12:50:23.186351634Z"
  },
  "schema": {
    "fields": [
      {
        "field": "device",
        "optional": false,
        "type": "string"
      },
      {
        "field": "seq",
        "optional": false,
        "type": "int64"
      },
      {
        "field": "time",
        "optional": false,
        "type": "string"
      },
      {
        "field": "temperature_c",
        "optional": false,
        "type": "double"
      },
      {
        "field": "humidity_percent",
        "optional": false,
        "type": "double"
      }
    ],
    "name": "reading",
    "optional": false,
    "type": "struct"
  }
}
```
<!-- /guide -->

### 2. Into the sinks

A sink is a consumer group: Kafka Connect names each sink's group `connect-` and the connector's name, and the Flink job names its own. As a sink writes, it commits how far it got in each partition. The tap asks Kafka for each group's committed offsets every two seconds, with describe rights only. When a group's offset passes a record the tap read, that reading has reached the sink:

<!-- guide:rule hop=group:connect-jdbc-sink -->
```yaml
  - name: the JDBC sink to Postgres
    kind: group
    match: connect-jdbc-sink
    topic: readings
    verify:
      postgres_env: HOPWAKE_VERIFY_POSTGRES
      query: SELECT 1 FROM readings WHERE device = $1 AND seq = $2
```
<!-- /guide -->

A sink commits only after it wrote, so a reading counts as reached a little after it was stored: when Connect flushes its offsets, every two seconds here, or when Flink completes a checkpoint, every five. Hopwake cannot see the row in Postgres or the file in the bucket; it sees the sink say it is done with the reading.

The three sinks read the same topic side by side, so each is a channel of its own, with a route of two hops:

```yaml
routes:
  - name: database
    types: [reading]
    steps:
      - hop: kafka:readings
      - hop: group:connect-jdbc-sink
        via: jdbc sink
  - name: archive
    ...
```

With one route through all three, a sink that stopped would hide behind the others that still run.

The hops above are the database channel's; the same reading reaches the object storage and the minute averages on channels of their own.

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 714ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach the database sink" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sinks-device-dark.png">
  <img alt="The device page for dev-01: its readings reach the database sink" src="img/sinks-device-light.png" width="900">
</picture>
<!-- /guide -->

## Break the sinks

| Device | What was planted |
| --- | --- |
| `dev-07` | leaves out its temperature, which its schema says is required |
| `dev-08` | its records carry an `archived` header, and a routing transform in the JDBC sink, meant for archived devices, writes them to another table |

**A reading the sinks cannot take.** Kafka Connect's JSON converter cannot turn `dev-07`'s reading into a row or a record, so each Connect sink sends it to its dead-letter topic, with the error in a header, and goes on. Its committed offset moves past the reading all the same: offsets alone would say it arrived. The tap reads the dead-letter topics as sources with the `dead-letter` role, and a reading a dead letter names for a sink does not count as having reached it:

<!-- guide:rule hop=kafka:readings.dlq.jdbc -->
```yaml
  - name: readings the JDBC sink could not take
    kind: kafka
    match: readings.dlq.jdbc
    device_field: payload.device
    seq_field: payload.seq
    as_type: reading
    role: dead-letter
    rejects: group:connect-jdbc-sink
    reason_header: __connect.errors.exception.message
```
<!-- /guide -->

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-07` | stopped | dev-07: the jdbc sink rejected 74 readings since 12:47:45 UTC: Invalid null value for required FLOAT64 field. |
| `dev-08` | stopped | dev-08: the jdbc sink rejected 74 readings since 12:47:45 UTC: committed, but the store has no row for it. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-07: the JDBC sink rejects its readings, with Kafka Connect's reason" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sinks-stopped-dark.png">
  <img alt="The device page for dev-07: the JDBC sink rejects its readings, with Kafka Connect's reason" src="img/sinks-stopped-light.png" width="900">
</picture>
<!-- /guide -->

The Flink job reads the field as missing and goes on, so `dev-07` still reaches the minute averages: each sink is judged on its own.

**A sink that commits what it did not write where you look.** `dev-08`'s readings are written, and the JDBC sink commits past them, but to `readings_archive`, not `readings`. Offsets alone would say they arrived. The JDBC sink's group source checks the table before it believes a commit, with a read-only user:

```yaml
  - name: the JDBC sink to Postgres
    kind: group
    match: connect-jdbc-sink
    topic: readings
    verify:
      postgres_env: HOPWAKE_VERIFY_POSTGRES     # the read-only connection string
      query: SELECT 1 FROM readings WHERE device = $1 AND seq = $2
```

The tap looks each committed reading up, three times five seconds apart for a sink that writes a little after it commits. When the table still has no row, the reading is refused at the sink, with the reason *committed, but the store has no row for it*, and `dev-08` shows as rejected by the JDBC sink below. When the store cannot be asked at all, the tap believes the commit, as without `verify`, and says so in its log.

## Make it yours

Add a `group` source per sink, with the group's ID and the topic it reads (the tap must read that topic too), and a route per sink ([rules file](../rules.md#consumer-groups)). Where a commit is not proof enough, give the sink's source `verify` with a read-only query on its store. Give the tap's Kafka user describe rights on those groups. For each Connect sink with a dead-letter topic, add the topic as a `dead-letter` source that `rejects` the sink's group hop, with `reason_header: __connect.errors.exception.message`; turn on `errors.deadletterqueue.context.headers.enable` in the connector so the header is there. A Flink job commits its offsets to Kafka only with checkpointing on.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/sinks/compose.yaml down -v
```

## Next steps

- [Schema Registry](registry.md): Avro and Protobuf records decoded by the registry, and a store that refuses readings with a reason.
- [MQTT and Kafka](mqtt-kafka.md): Protobuf over MQTT 5 and hooks in five languages.
