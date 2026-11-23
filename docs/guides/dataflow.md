# Follow a reading through Pub/Sub, Dataflow and BigQuery

**Level:** intermediate · **Time:** about 20 minutes · **Scenario:** [`reference/dataflow`](../../reference/dataflow/), on Google's Pub/Sub emulator and a BigQuery emulator

A gateway publishes ten devices' readings to the Pub/Sub topic `telemetry`. A Dataflow job, an Apache Beam job in Java, reads its subscription there, keeps the readings from the sites it knows, and writes each one to the BigQuery table `telemetry.readings`. A reading BigQuery refuses goes to the topic `readings-dead`, with BigQuery's reason. This is the shape most Google Cloud IoT pipelines take since Google retired IoT Core: a broker or gateway into Pub/Sub, then Dataflow, then BigQuery.

In this guide we follow **one real reading** from the topic into BigQuery, see how Hopwake follows a Dataflow job and a warehouse it cannot hook, and then look at two faults: a job that quietly leaves a device out, and rows BigQuery refuses.

**What you'll learn**

- how the Java hook marks a step inside a Dataflow job;
- how the tap asks BigQuery, read-only, which rows arrived, and what that costs;
- how BigQuery's refusals become a rejection with BigQuery's own reason.

<!-- guide:captured -->
*Values captured from a run on 23 November 2026, the Dataflow scenario on Google's Pub/Sub emulator and a BigQuery emulator, the job on Beam's direct runner, on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dataflow-pipeline-dark.svg">
  <img alt="A gateway publishes to the topic telemetry; a Dataflow job reads its subscription there, marks each reading it parsed with the hook, and writes it to the BigQuery table telemetry.readings; what BigQuery refuses goes to the topic readings-dead. The tap reads both topics through subscriptions of its own and asks BigQuery which rows arrived." src="img/dataflow-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 3 GB of free memory.
- The repository cloned; commands run from its root.

The emulators need no Google Cloud account; locally the job runs on Beam's direct runner, the same code Dataflow runs. `scripts/cloud-gcp-dataflow.sh up`, `run` and `down` run the same pipeline on a project of yours, with the job on Dataflow and Hopwake on GKE Autopilot ([Managed clouds](../clouds.md#running-them-for-real)).

## Start the pipeline and Hopwake

`scripts/try.sh dataflow` does all of this in one go, with the faults a minute in, and prints what Hopwake finds. Step by step:

```bash
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
  docker compose -f reference/dataflow/compose.yaml up -d --build
HOPWAKE_RULES=../reference/dataflow/rules.yaml HOPWAKE_FLEET=../reference/dataflow/fleet.txt \
HOPWAKE_NETWORK=hopwake-dataflow_default TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085 \
HOPWAKE_STORE_BIGQUERY='project=hopwake-local;endpoint=http://bigquery:9050' \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the Dataflow pipeline: ten devices and the two that need attention" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dataflow-fleet-dark.png">
  <img alt="Hopwake's fleet page for the Dataflow pipeline: ten devices and the two that need attention" src="img/dataflow-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one reading

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Telemetry topic (`pubsub:telemetry`) | tap | receive | 0 ms |
| 2 | Readings job (`hook:dataflow.parsed`) | hook in Dataflow job | receive | 18 ms |
| 3 | BigQuery (`store:bigquery`) | tap | store | 244 ms |
<!-- /guide -->

Each device counts its readings, the job keeps the count, and BigQuery stores it, so a reading is known by the device and that number at every hop:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `dataflow` |
| device | `dev-01` |
| sequence number | `167` |
| **journey ID** | **`926e12aa5ad99c76097eefda2e4d7f9b`** |
<!-- /guide -->

### 1. The telemetry topic

The tap reads the topic through a subscription of its own, `hopwake-tap.telemetry`, so it takes nothing from the job's subscription ([the Pub/Sub guide](pubsub.md) shows why):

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
  "seq": 167,
  "site": "s1",
  "temperature_c": 18.37,
  "time": "2026-11-23T08:26:48.792584679Z"
}
```
<!-- /guide -->

### 2. Parsed by the Dataflow job

The job marks each reading it parsed with Hopwake's Java hook, in the step that parses it. On Dataflow the marks go from the workers to the collector over the network they share; for a watched device the hook adds the row as parsed:

```java
hook = Hook.create(HookConfig.forHop("hook:dataflow.parsed").service("readings-job")
        .tenant(tenant).endpoint(endpoint).token(token));
...
hook.mark(Op.RECEIVE, device, seq, () -> new Gson().toJson(row));
```

<!-- guide:rule hop=hook:dataflow.parsed -->
```yaml
  - name: the readings job, after parsing
    kind: hook
    match: dataflow.parsed
```
<!-- /guide -->

### 3. Arrived in BigQuery

Nothing of the team's runs after the write, and BigQuery offers no stream of what it took in, so the tap asks BigQuery, read-only, which rows arrived since it last asked. The table's `arrived` column says when a row arrived: BigQuery fills it from the column's default, `CURRENT_TIMESTAMP()`, on every streaming insert (the emulator ignores column defaults, so locally the job fills it):

<!-- guide:rule hop=store:bigquery -->
```yaml
  - name: rows BigQuery has
    kind: store
    match: bigquery
    store:
      driver: bigquery
      dsn_env: HOPWAKE_STORE_BIGQUERY
      query: SELECT device, seq, site, temperature_c, humidity_percent, arrived AS `at` FROM telemetry.readings WHERE arrived > {from} AND arrived <= {to}
      every: 15s
      lag: 10s
    device_field: device
    seq_field: seq
```
<!-- /guide -->

<!-- guide:payload hop=store:bigquery -->
```json
{
  "at": "2026-11-23T08:26:49.093635Z",
  "device": "dev-01",
  "humidity_percent": 53,
  "seq": 167,
  "site": "s1",
  "temperature_c": 18.37
}
```
<!-- /guide -->

<!-- guide:verdict device=dev-01 -->
> dev-01: readings reach every hop, 16ms from first to last.
<!-- /guide -->

<!-- guide:screenshot name=device alt="The device page for dev-01: its readings reach every hop" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dataflow-device-dark.png">
  <img alt="The device page for dev-01: its readings reach every hop" src="img/dataflow-device-light.png" width="900">
</picture>
<!-- /guide -->

Asking costs what BigQuery bills for the bytes each question reads. On a real project the tap's 67 questions in 16 minutes were billed nothing, with the table partitioned by `arrived` and holding a few thousand rows. A large table is billed by what a question reads, so keep it partitioned by `arrived`, so each question reads only today's rows, and for a fleet that runs all month ask every minute or less often ([rules](../rules.md#store-sources)).

## How the job changes the fields

While `dev-02` is watched, the hook sends the row the job parsed and the tap keeps the rows BigQuery returned, so Hopwake pairs the same reading at each hop. From the topic to the job:

<!-- guide:mapping from=pubsub:telemetry to=hook:dataflow.parsed -->
From 137 paired readings of 2 watched devices:

| Field at `hook:dataflow.parsed` | Proposed from `pubsub:telemetry` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `humidity_percent` | `humidity_percent` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temperature_c` | `temperature_c` | equal |
| `time` | `time` | equal |
<!-- /guide -->

From the job to BigQuery:

<!-- guide:mapping from=hook:dataflow.parsed to=store:bigquery -->
From 122 paired readings of 2 watched devices:

| Field at `store:bigquery` | Proposed from `hook:dataflow.parsed` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `humidity_percent` | `humidity_percent` | equal |
| `seq` | `seq` | equal |
| `site` | `site` | equal |
| `temperature_c` | `temperature_c` | equal |

Not passed on: `time`.

Added at this hop: `at`.
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `dev-03` | moves to a new site, `s4`; the job keeps readings only from the sites in its `--knownSites`, and leaves the rest out without a word |
| `dev-07` | gets a firmware that sends its humidity as text, `"n/a"`; BigQuery refuses the rows, and the job sends them to `readings-dead` with BigQuery's reason |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `dev-03` | stopped | dev-03: readings stop at Dataflow job. 97 readings since 08:23:14 UTC reached pubsub:telemetry and never arrived at hook:dataflow.parsed. |
| `dev-07` | stopped | dev-07: the BigQuery insert rejected 97 readings since 08:23:14 UTC: BigQuery refused it: strconv.ParseFloat: parsing "eyJoZWFkZXIiOiJzdHJpbmciLCJib2R5Ijoibi9hIn0=": invalid syntax. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for dev-03: its readings reach the telemetry topic and never the job's parse step" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dataflow-stopped-dark.png">
  <img alt="The device page for dev-03: its readings reach the telemetry topic and never the job's parse step" src="img/dataflow-stopped-light.png" width="900">
</picture>
<!-- /guide -->

**A job that leaves a device out.** The job filters by site, as its configuration says, and nothing records what it leaves out except a counter in the job's metrics. The tap still sees `dev-03` on `telemetry`, the hook never marks it, and Hopwake says the readings stop at the job.

**Rows BigQuery refuses.** A streaming insert answers each refused row with a reason. The job publishes the reading to `readings-dead` with that reason in the `reason` attribute; the tap reads the topic as a dead-letter source for the BigQuery hop:

<!-- guide:rule hop=pubsub:readings-dead -->
```yaml
  - name: readings the job sent to the dead-letter topic
    kind: pubsub
    match: readings-dead
    device_header: device
    seq_field: seq
    role: dead-letter
    rejects: store:bigquery
    reason_header: reason
```
<!-- /guide -->

The emulator refuses a bad value with a terse parser message. On a real project, with the job on Dataflow and Hopwake on GKE, BigQuery's own words came through: *dev-07: the bigquery insert rejected 115 readings since 07:21:03 UTC: BigQuery refused it: Cannot convert value to floating point (bad value): n/a.*

## Make it yours

- **The job.** Add the Java hook to the step whose output you want to see, and give it Hopwake's collector as its endpoint: on Dataflow, an address the workers reach in their network, such as an internal load balancer in front of the collector on GKE ([Helm chart](../../deploy/helm/README.md)). Give the hook a token of its own (`collector.senders`).
- **BigQuery.** Add a `store` source with `driver: bigquery` ([rules](../rules.md#store-sources)), and give the tap `roles/bigquery.dataViewer` on the dataset and `roles/bigquery.jobUser` on the project. On GKE grant them to the tap's Kubernetes service account (`tap.serviceAccount`), so it needs no key.
- **Dead letters.** If the job writes with `BigQueryIO`, read its failed-inserts output and publish it to a topic with the reason, as this job does.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/dataflow/compose.yaml down -v
```

## Next steps

- [Google Cloud Pub/Sub](pubsub.md): topics, a filtered subscription and Pub/Sub's own dead letters.
- [Stores](stores.md): Postgres and Azure Data Explorer asked the same way.
