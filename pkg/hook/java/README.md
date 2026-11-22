# Hopwake hook for Java

Two artifacts, both Java 17 or later:

- `hopwake-hook`: the hook itself. No dependencies.
- `hopwake-spring-boot-starter`: the hook as Spring beans, for Spring Boot 3 and 4. It can also
  mark what `@KafkaListener` methods handled and what `KafkaTemplate` sent.

The contract all hooks follow, in every language, is in [docs/hooks.md](../../../docs/hooks.md).

## Plain Java

```java
Hook stored = Hook.create(HookConfig.forHop("hook:latest.stored").tenant("fleet"));

// a reading with a sequence number
stored.mark(Op.STORE, "dev-00042", 1683);

// a reading known by its message type and the time the device gave it,
// teaching Hopwake that this device is system 100042 further down
stored.markTimeTeach(Op.STORE, serial, "assetId", "100042", "telemetry.measurements.Measurement", measuredAt);

// a later hop that only knows the asset ID; false while Hopwake has not learned it
served.markTimeAlias(Op.SERVE, "assetId", "100042", "telemetry.measurements.Measurement", measuredAt);

// an ingest endpoint that took a reading in, and one it refused, with the reason
ingest.mark(Op.RECEIVE, "dev-00042", 1684);
ingest.mark(Op.DROP, Reading.seq("dev-00042", 1685).reason("humidity_percent 140 is outside 0 to 100"));
```

The ops are `STORE`, `SERVE`, `RECEIVE` (the service took the reading in, such as an ingest
endpoint accepting a device's request), `ROUTE` (it passed the reading on and where it went
acknowledged it) and `DROP` (it refused or lost the reading). Give a reason with
`Reading.reason(...)`; only a `DROP` mark sends it, and only when it is not empty.

Marks are queued and sent once a second from a daemon thread. A mark never blocks or throws;
when Hopwake cannot be reached, marks are dropped and counted (`dropped()`). Close the hook on
shutdown to send what is left.

### Payload samples

While someone watches a device in Hopwake, a mark can carry the reading as the service holds it at
that hop, as JSON: the row it stored, the response it served (see "Payload samples" in
`docs/hooks.md`). The hook follows Hopwake's capture list (`HOPWAKE_API`, every 5 s), sends the
payload only for watched devices, blanks the fields the project redacts, and drops payloads that
are not JSON objects or are larger than 16 KB. Give it as a supplier, and it is built only then:

```java
stored.mark(Op.STORE, Reading.time(serial, type, measuredAt).payload(() -> rowJson(row)));
stored.markTime(Op.STORE, serial, type, measuredAt, () -> rowJson(row));
if (stored.watching(serial)) { ... }
```

Whatever the supplier throws is ignored; the mark is sent without a payload.

### Aggregated outputs

A job that builds totals marks each output with what went in (see "Aggregated outputs" in `docs/hooks.md`):

```java
Hook slices = Hook.create(HookConfig.forHop("hook:slices.made").tenant("fleet"));
slices.markWindow(Window.of("delta", "100046", dayStart, dayEnd)
        .inputHop("hook:series.stored").inputs(276).devices(List.of("assetId:100046"))
        .output("{\"total_kwh\":4.2}"));
```

## Spring Boot

Add the starter and set the tenant:

```yaml
hopwake:
  tenant: fleet
  time-precision: 1s          # as time_precision in the rules file
  # endpoint and api default to HOPWAKE_OTLP_ENDPOINT and HOPWAKE_API
```

Then take hooks from the `Hooks` bean:

```java
@Service
class LatestReadings {
    private final Hooks hooks;
    LatestReadings(Hooks hooks) { this.hooks = hooks; }

    void store(String serial, long assetId, Measurement m) {
        cache.put(serial, m);
        hooks.mark("hook:latest.stored", Op.STORE,
                Reading.time(serial, "telemetry.measurements.Measurement", toInstant(m.getMeasurementTime()))
                       .teach("assetId", Long.toString(assetId)));
    }
}
```

`hopwake.enabled: false` turns every hook into a no-op. The service name on the spans is
`spring.application.name` unless `hopwake.service` is set.

### Marking Kafka topics

The starter can mark records itself: a record a listener handled without an exception
(`on: consume`, op `receive`) or a record the broker acknowledged (`on: send`, op `route`).
It works with record and batch listeners, and keeps any interceptor or producer listener the
application set.

```yaml
hopwake:
  kafka:
    marks:
      - topic: telemetry.measurements.raw
        hop: hook:measurement-service.received
      - topic: series.ingress.raw
        hop: hook:measurement-service.sent
        on: send
```

Each hop must be a hook source in the rules file. The starter needs to know which reading a record
carries. By default it reads headers (`hopwake.kafka.device-header` or the record key, and
`seq-header`, or `time-header` with `type-header`). When the reading is identified by the payload,
define a `KafkaReadingResolver` bean:

```java
@Bean
KafkaReadingResolver readings() {
    return (topic, key, value, headers) -> value instanceof Ems.Measurement m
            ? Reading.time((String) key, "telemetry.measurements.Measurement", toInstant(m.getMeasurementTime()))
            : null;
}
```

Records it returns null for are not marked. A reading given a payload
(`Reading.time(...).payload(() -> toJson(m))`) makes the receive and route marks carry it while
the device is watched.

## Building and testing

```bash
mvn verify            # Spring Boot 3
mvn -Pboot4 verify    # Spring Boot 4
```

The tests check every journey ID in the shared vectors and run the starter against an embedded
Kafka broker. The wire check runs the conformance program against `cmd/hookcheck`:

```bash
scripts/check-hooks.sh java
```
