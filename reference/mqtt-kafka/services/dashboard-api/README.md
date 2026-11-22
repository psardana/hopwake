# dashboard-api (.NET)

The MQTT and Kafka pipeline's dashboard API as an ASP.NET Core service. It does
what `reference/dashboardapi` does:

    GET /v1/assets/{assetId}/dashboard

1. Finds the asset's device serial in the asset registry (`serial,assetId` per
   line, `#` for comments). An unknown asset is `404 unknown asset`.
2. Asks the measurements API for `GET {DASHBOARD_API}/v1/devices/{serial}/readings/latest`
   (5 s, at most 4 MiB read). No answer is `502 upstream unavailable`; a status
   other than 200 or a body that is not a list of latest readings is `502 upstream error`.
3. Marks each reading served, once, on the hop `hook:dashboardapi.served` as
   service `dashboard-api`: by serial, message type and
   measurement time. While Hopwake watches the device, the mark carries the
   value served for that reading (`{"message_type", "measurement_time", "data"}`)
   as its payload; for other devices it is never built.
4. Answers `{"latest": [{"message_type", "measurement_time", "data"}], "assetId"}`.

## Settings

| Environment | Default |
| --- | --- |
| `DASHBOARD_LISTEN` | `:8082` |
| `DASHBOARD_API` | `http://localhost:8081` |
| `DASHBOARD_ASSETS` | `assets.csv` |
| `HOPWAKE_OTLP_ENDPOINT` | unset: nothing is marked |
| `HOPWAKE_TENANT` | `reference` |
| `HOPWAKE_TIME_PRECISION`, `HOPWAKE_API` | as the .NET hook reads them |

## Build and run

From the repository root:

```sh
docker build -f reference/mqtt-kafka/services/dashboard-api/Dockerfile -t hopwake-mqtt-kafka-dashboard-api-dotnet .
```

In `reference/mqtt-kafka/compose.yaml`, the `dashboard-api` service builds from
this Dockerfile:

```yaml
    build: {context: ../.., dockerfile: reference/mqtt-kafka/services/dashboard-api/Dockerfile}
```

Locally:

```sh
DASHBOARD_ASSETS=../../assets.csv dotnet run --project src/DashboardApi
```

## Test

```sh
dotnet test
```

The tests cover the asset registry, reading the API's answer and writing the app's,
marking once (with a fake and with the real hook against a local receiver),
and the endpoint's status codes against a stand-in API.
