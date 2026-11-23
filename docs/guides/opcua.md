# Follow a value from a controller through an OPC UA gateway

**Level:** intermediate · **Time:** about 15 minutes · **Scenario:** [`reference/opcua`](../../reference/opcua/)

Two controllers expose their values over OPC UA: each is Microsoft's OPC PLC simulator with five counters that change every two seconds. A gateway subscribes to them and forwards every change over MQTT to `controllers/<controller>/<node>/telemetry`, the way an OPC UA gateway brings a plant's controllers into a pipeline.

In this guide we follow **one real value** from a controller to the gateway's topic, see how the tap reads the controllers themselves, read-only, and then break the gateway twice: a tag that falls out of its configuration, and a tag whose type changes in an update.

**What you'll learn**

- how an `opcua` source subscribes to a server's nodes, read-only, and what rights that takes;
- how a node's value change becomes a reading Hopwake follows across the gateway;
- what a gateway that changes its output format looks like.

<!-- guide:captured -->
*Values captured from a run on 23 November 2026, the OPC UA scenario on one machine (`go run ./cmd/guidedoc capture`).*
<!-- /guide -->

> [!NOTE]
> Every value below was captured from a real run by `cmd/guidedoc`, and CI checks the guide still matches it. Your run will show other numbers and times, in the same shape.

## The pipeline

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/opcua-pipeline-dark.svg">
  <img alt="Two controllers expose counters over OPC UA; a gateway subscribes to them and forwards each change over MQTT. The tap subscribes to the controllers' nodes, read-only, and reads the gateway's topic." src="img/opcua-pipeline-light.svg" width="900">
</picture>

## Before you begin

- Docker with Compose, and about 2 GB of free memory.
- The repository cloned; commands run from its root.

## Start the pipeline and Hopwake

`scripts/try.sh opcua` does all of this in one go. Step by step:

```bash
docker compose -f reference/opcua/compose.yaml up -d --build
HOPWAKE_RULES=../reference/opcua/rules.yaml HOPWAKE_FLEET=../reference/opcua/fleet.txt \
HOPWAKE_NETWORK=hopwake-opcua_default HOPWAKE_OPCUA_PASSWORD=hopwake-tap \
  docker compose -f deploy/compose.yaml up -d --build
```

Open <http://localhost:8090> and sign in as `owner@hopwake.test` with the password `hopwake-owner`. The faults start two minutes after the pipeline does.

<!-- guide:screenshot name=fleet alt="Hopwake's fleet page for the controllers: ten nodes, and the two the gateway no longer forwards as it should" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/opcua-fleet-dark.png">
  <img alt="Hopwake's fleet page for the controllers: ten nodes, and the two the gateway no longer forwards as it should" src="img/opcua-fleet-light.png" width="900">
</picture>
<!-- /guide -->

## Follow one value

<!-- guide:hops -->
| # | Hop | Seen by | Op | After the first hop |
| --- | --- | --- | --- | --- |
| 1 | Controllers (`opcua:controllers`) | tap | receive | 0 ms |
| 2 | Gateway's topic (`mqtt:controllers/+/+/telemetry`) | tap | receive | 305 ms |
<!-- /guide -->

Each node here is a counter: its value goes up by one at each change, so the value numbers the readings, and the tap and the gateway work out the same journey ID from it:

<!-- guide:journey-id -->
| Field | Value |
| --- | --- |
| project (tenant) | `opcua` |
| device | `plc-1/SlowUInt1` |
| sequence number | `132` |
| **journey ID** | **`8604e6b3dfb8f231716ffd02ca808803`** |
<!-- /guide -->

### 1. The controllers

The tap opens one session per controller, as the controllers' default, non-privileged user, and subscribes to each node: the server sends every change of its value. The tap never writes a node or calls a method. A node's name in the device is the last part of its ID, so `ns=3;s=SlowUInt1` on `plc-1` is the device `plc-1/SlowUInt1`:

<!-- guide:rule hop=opcua:controllers -->
```yaml
  - name: what the controllers hold
    kind: opcua
    match: controllers
    opcua:
      servers:
        - {name: plc-1, endpoint: "opc.tcp://plc-1:50000"}
        - {name: plc-2, endpoint: "opc.tcp://plc-2:50000"}
      nodes: ["ns=3;s=SlowUInt1", "ns=3;s=SlowUInt2", "ns=3;s=SlowUInt3", "ns=3;s=SlowUInt4", "ns=3;s=SlowUInt5"]
      user: hopwake-tap
      password_env: HOPWAKE_OPCUA_PASSWORD
      security: sign_and_encrypt
    device_field: device
    seq_field: value
```
<!-- /guide -->

<!-- guide:payload hop=opcua:controllers -->
```json
{
  "device": "plc-1/SlowUInt1",
  "source_time": "2026-11-23T04:52:21.3863184Z",
  "value": 132
}
```
<!-- /guide -->

### 2. The gateway's topic

The gateway, signed in as the controllers' admin user, forwards each change over MQTT with the same fields:

<!-- guide:rule hop=mqtt:controllers/+/+/telemetry -->
```yaml
  - name: what the gateway forwards
    kind: mqtt
    match: controllers/+/+/telemetry
    device_field: device
    seq_field: value
```
<!-- /guide -->

<!-- guide:verdict device=plc-1/SlowUInt1 -->
> plc-1/SlowUInt1: readings reach every hop, 305ms from first to last.
<!-- /guide -->

## How the gateway changes the fields

<!-- guide:mapping from=opcua:controllers to=mqtt:controllers/+/+/telemetry -->
From 102 paired readings of 2 watched devices:

| Field at `mqtt:controllers/+/+/telemetry` | Proposed from `opcua:controllers` | Kind |
| --- | --- | --- |
| `device` | `device` | equal |
| `source_time` | `source_time` | equal |
| `value` | `value` | equal |
<!-- /guide -->

## Break it

| Device | What was planted |
| --- | --- |
| `plc-2/SlowUInt3` | falls out of the gateway's configuration: its changes are no longer forwarded |
| `plc-1/SlowUInt5` | after a gateway update, its value is forwarded in OPC UA's own JSON encoding, `{"Type": 7, "Body": 135}` |

<!-- guide:verdicts -->
| Device | State | What Hopwake says |
| --- | --- | --- |
| `plc-1/SlowUInt5` | stopped | plc-1/SlowUInt5: readings stop at gateway. 68 readings since 04:49:55 UTC reached opcua:controllers and never arrived at mqtt:controllers/+/+/telemetry. 74 readings arrived at mqtt:controllers/+/+/telemetry but could not be numbered there: "value" holds an object, not a sequence number. |
| `plc-2/SlowUInt3` | stopped | plc-2/SlowUInt3: readings stop at gateway. 68 readings since 04:49:55 UTC reached opcua:controllers and never arrived at mqtt:controllers/+/+/telemetry. |
<!-- /guide -->

<!-- guide:screenshot name=stopped alt="The device page for plc-2/SlowUInt3: its values reach the controllers and never the gateway's topic" -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/opcua-stopped-dark.png">
  <img alt="The device page for plc-2/SlowUInt3: its values reach the controllers and never the gateway's topic" src="img/opcua-stopped-light.png" width="900">
</picture>
<!-- /guide -->

A value forwarded in another encoding no longer numbers the reading at the gateway's topic (`seq_field: value` finds an object, not a number), so it cannot be tied to the controller's value, and the readings stop at the gateway as for the tag it dropped. The two are told apart all the same: the tap records each reading it could not number beside the gateway's topic, with why, so the verdict for `plc-1/SlowUInt5` says its readings arrive there but cannot be numbered, while `plc-2/SlowUInt3`'s never arrive at all.

## Make it yours

Add an `opcua` source with your controllers' endpoints and the nodes you care about, and a user that may browse, read and subscribe to them, nothing more ([rules file](../rules.md#opc-ua-sources), [tap](../tap.md)). A counter or sequence node numbers readings by its value; otherwise use `time_field: source_time`, the server's timestamp of the change, and have the gateway forward it. Where the plant requires it, add `security: sign_and_encrypt` and give the tap a certificate the servers trust (`TAP_OPCUA_CERT`, `TAP_OPCUA_KEY`); this scenario's controllers accept the tap's on their own.

## Clean up

```bash
docker compose -f deploy/compose.yaml down -v
docker compose -f reference/opcua/compose.yaml down -v
```

## Next steps

- [Sparkplug B](sparkplug.md): edge nodes that publish their metrics over MQTT themselves.
- [Plants](plants.md): one verdict for a plant whose devices fail together.
