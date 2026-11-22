# Follow readings into stores that take them by themselves

**Level:** intermediate · **Time:** about 20 minutes · **Scenario:** [`reference/stores`](../../reference/stores/), Azure Data Explorer on Microsoft's emulator

Ten sensors publish their readings over MQTT. Two stores take them in by themselves, with no code of the team's in between: a warehouse on Postgres, whose ingestion stamps when each row arrived, and Azure Data Explorer, which keeps each row's ingestion time. This is how Data Explorer works when it pulls from Event Hubs through its own data connection: nothing of the team's runs between the stream and the table, so there is no place for a hook, and no consumer group the tap can follow.

In this guide we follow **one real reading** from a sensor into both stores, see how the tap asks each store, read-only, which readings arrived, and then break each store's ingestion for one sensor.

**What you'll learn**

- how a `store` source asks a store which readings arrived, by arrival time, read-only;
- why to ask by arrival time and a little in the past, so late readings and rows still being written are found;
- how one channel per store shows which store lost a reading.

<!-- guide:captured -->
*Values captured from a run on 22 November 2026, the stores scenario on one machine, Data Explorer on Microsoft's emulator (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/stores-pipeline-dark.svg">
  <img alt="Sensors publish over MQTT; the stores' own ingestion, with no team code, writes each reading to a warehouse on Postgres and to Azure Data Explorer. The tap reads the broker and asks each store which readings arrived." src="img/stores-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 4 GB of free memory: the Data Explorer emulator needs most of it.
- The emulator starts only once you accept [Microsoft's licence terms](https://aka.ms/adx.emulator.license) for it ([about the emulator](https://learn.microsoft.com/en-us/azure/data-explorer/kusto-emulator-overview)). It runs Data Explorer's query engine, without its managed ingestion, so the scenario's loader ingests with commands. It runs on x86-64 only: on Apple silicon its engine does not start under emulation. There, run it on an x86-64 machine (`docker run -e ACCEPT_EULA=Y -p 8080:8080` with the image in the scenario's compose file), reach it through an SSH tunnel, and give its address: `EXPLORER_URL=http://host.docker.internal:18080 ACCEPT_EULA=Y scripts/try.sh stores`. `scripts/stores-azure.sh` runs the same pipeline against a real Data Explorer instead, taking readings from Event Hubs through its own data connection.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`ACCEPT_EULA=Y scripts/try.sh stores` does all of this in one go. Step by step:

```bash
ACCEPT_EULA=Y docker compose -f reference/stores/compose.yaml up -d --build
HOPWAKE_RULES=../reference/stores/rules.yaml HOPWAKE_FLEET=../reference/stores/fleet.txt \
HOPWAKE_NETWORK=hopwake-stores_default \
HOPWAKE_STORE_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse \
HOPWAKE_STORE_ADX='Data Source=http://explorer:8080' \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the stores: one channel per store, and the two devices each store lost" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/stores-fleet-dark.png">
  <img alt="Hopwake's fleet page for the stores: one channel per store, and the two devices each store lost" src="img/stores-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Sensors (`mqtt:sensors/+/telemetry`) | tap | receive | 0 ms |
| 2 | Warehouse (`store:warehouse`) | tap | store | 670 ms |
<!-- /guide -->

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `stores` |
| device | `dev-01` |
| sequence number | `159` |
| **journey ID** | **`e6f1ec0bdfe9bc8e7cc7376dd39f161e`** |
<!-- /guide -->

### 1. The sensors' topic

<!-- guide:rule hop=mqtt:sensors/+/telemetry -->
```yaml
  - name: readings the sensors published
    kind: mqtt
    match: sensors/+/telemetry
    device_from_topic: sensors/{device}/telemetry
    seq_field: seq
    as_type: reading
```
<!-- /guide -->

<!-- guide:payload hop=mqtt:sensors/+/telemetry -->
```json
{
  "device": "dev-01",
  "seq": 159,
  "temperature_c": 17.67,
  "time": "2026-11-22T20:48:40.66228346Z"
}
```
<!-- /guide -->

### 2. Kept by the warehouse

The tap asks the warehouse every 10 seconds which rows arrived in the last window, as a user that may only read the table. The window ends 5 seconds in the past, so rows still being written are counted next time:

<!-- guide:rule hop=store:warehouse -->
```yaml
  - name: rows the warehouse has
    kind: store
    match: warehouse
    store:
      driver: postgres
      dsn_env: HOPWAKE_STORE_POSTGRES
      query: SELECT device, seq, ingested_at AS at FROM readings WHERE ingested_at > {from} AND ingested_at <= {to}
      every: 10s
      lag: 5s
    device_field: device
    seq_field: seq
    as_type: reading
```
<!-- /guide -->

### 3. Kept by Data Explorer

Data Explorer is asked the same way, by each row's ingestion time. Asking by when a row arrived, not by the reading's own time, finds a reading that arrives late too:

<!-- guide:rule hop=store:explorer -->
```yaml
  - name: rows Data Explorer ingested
    kind: store
    match: explorer
    store:
      driver: adx
      dsn_env: HOPWAKE_STORE_ADX
      database: NetDefaultDB
      query: Readings | where ingestion_time() > {from} and ingestion_time() <= {to} | project device, seq, at = ingestion_time()
      every: 10s
      lag: 5s
    device_field: device
    seq_field: seq
    as_type: reading
```
<!-- /guide -->

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 668ms from first to last.
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `dev-05` | Data Explorer's ingestion leaves its readings out, as a mapping that no longer fits the device's readings would |
| `dev-06` | the warehouse's ingestion leaves its readings out |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-05` | stopped | dev-05: readings stop at data connection. 87 readings since 20:45:28 UTC reached mqtt:sensors/+/telemetry and never arrived at store:explorer. |
| `dev-06` | stopped | dev-06: readings stop at warehouse ingestion. 87 readings since 20:45:28 UTC reached mqtt:sensors/+/telemetry and never arrived at store:warehouse. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-05: its readings reach the sensors' topic and never Data Explorer" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/stores-stopped-dark.png">
  <img alt="The device page for dev-05: its readings reach the sensors' topic and never Data Explorer" src="img/stores-stopped-light.png" width="900">
</picture>
<!-- /guide -->

Each store is a channel of its own, so the warehouse still counts dev-05 as healthy while Data Explorer does not, and the other way round for dev-06.

## Make it yours

Add a `store` source per store, with a read-only login in an environment variable and a query that returns the device and sequence number (or time) of each reading that arrived between `{from}` and `{to}` ([rules file](../rules.md#store-sources)). On real Data Explorer, give the tap's managed identity or app the `viewer` role on the database; with no credentials in the connection string, the tap signs in the usual Azure way.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
ACCEPT_EULA=Y docker compose -f reference/stores/compose.yaml down -v
```

## Next steps

- [Kafka Connect and Flink sinks](sinks.md): sinks followed by their consumer groups, and a commit checked against its store.
- [Azure IoT Hub](azure.md): the stream in front of Data Explorer, on real Azure.
