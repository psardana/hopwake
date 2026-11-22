# reports-api

Stands in for a reports API in the
MQTT and Kafka pipeline. It does what `reference/reportsapi` does, in Node 24 with no
dependencies and no build step:

    GET /api/v1/reports/{assetId}/power?minutes=5

It asks the measurements API for `/v1/assets/{assetId}/measurements/raw`
and answers with each reading's `time`, `consumptionKwh`, `generationKwh`
and `batteryPercent`. When the measurements API cannot be reached, or answers
with anything but 200 and a time series, it answers 502.

Each reading it serves is marked `hook:reports.served` once, by its asset ID
alias, through Hopwake's Node hook (service name `reports-api`).
A reading whose asset ID Hopwake has not learned yet is tried again on the
next request. While someone watches the asset's device in Hopwake, the mark
carries the item served for that reading (`time`, `consumptionKwh`,
`generationKwh`, `batteryPercent`) as its payload sample; for other devices
the item is not built for the mark at all.

## Settings

| Environment | Flag | Default |
| --- | --- | --- |
| `REPORTS_LISTEN` | `-listen` | `:8083` |
| `REPORTS_API` | `-api` | `http://localhost:8081` |
| `REPORTS_SERIES_TYPE` | `-series-type` | none |
| `HOPWAKE_OTLP_ENDPOINT` | | unset: nothing is marked |
| `HOPWAKE_TENANT` | | `reference` |
| `HOPWAKE_API` | | unset: no alias is known, nothing is marked |
| `HOPWAKE_TOKEN` | | unset: no token is sent |
| `HOPWAKE_TIME_PRECISION` | | the time as given |

## Files

- `server.ts`: the HTTP server, the call to the measurement API, marking.
- `reports.ts`: routing, reading the time series and writing the answer,
  marking once; no I/O.
- `hopwake-hook.ts`: a link to `pkg/hook/node/hopwake-hook.ts`. The image
  copies the file itself.

## Running

From the repository root:

```sh
node --experimental-strip-types --test reference/mqtt-kafka/services/reports-api/reports.test.ts

docker build -f reference/mqtt-kafka/services/reports-api/Dockerfile -t hopwake-mqtt-kafka-reports-node .
```

The `reports-api` service in `reference/mqtt-kafka/compose.yaml`
builds from this Dockerfile.
