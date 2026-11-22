# measurements-api (Rust)

The MQTT and Kafka pipeline's measurements API, in Rust, in place of the Go stand-in
`reference/measureapi`. It serves the same routes from the same tables and
marks `hook:api.served` through Hopwake's Rust hook (`pkg/hook/rust`).

```
GET /v1/assets/{assetId}/measurements/raw?minutes=15   time series from `series`, by asset ID
GET /v1/devices/{serial}/readings/latest           latest readings from `latest_readings`, by serial
GET /healthz
```

`minutes` is 1 to 1440, else 15; at most 2000 points, newest first. IDs
must match `^[A-Za-z0-9_-]{1,64}$` (400 otherwise), and a store that cannot
be reached gives 503. Bodies are JSON as Go writes it: RFC 3339 times in
UTC with trailing zeros trimmed, `data` compacted, `<`, `>`, `&` escaped.

Each reading is marked served the first time a response contains it: by
serial for latest readings, by the `assetId` alias for the time series. A
time-series reading whose alias Hopwake has not learned yet is tried again
on the next request.

While Hopwake watches the device, the mark carries the item served for the
reading as its payload: the latest reading or time-series point as a JSON object
with the field names in the response. It is built only for watched devices.

## Settings

| Environment | Flag | Default |
| --- | --- | --- |
| `API_LISTEN` | `-listen` | `:8081` |
| `API_DB` | `-db` | `postgres://localhost:5432/series` |
| `API_SERIES_TYPE` | `-series-type` | empty |

The hook reads `HOPWAKE_OTLP_ENDPOINT`, `HOPWAKE_TENANT` (default
`reference`), `HOPWAKE_TIME_PRECISION`, `HOPWAKE_API` (aliases and the
capture list for payloads) and `HOPWAKE_TOKEN`, and stays off when
`HOPWAKE_OTLP_ENDPOINT` is empty. Spans carry `service.name` `measurements-api`.

At start it tries the database 30 times, two seconds apart.

## Build and test

```sh
cargo test
docker build -f reference/mqtt-kafka/services/measurements-api/Dockerfile -t hopwake-mqtt-kafka-measurements-api-rs .   # from the repository root
```

In `reference/mqtt-kafka/compose.yaml`, the `measurements-api` service takes

```yaml
    build: {context: ../.., dockerfile: reference/mqtt-kafka/services/measurements-api/Dockerfile}
```

with its environment and port left as they are.
