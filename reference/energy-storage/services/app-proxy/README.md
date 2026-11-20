# app-proxy (.NET)

The energy-storage pipeline's app proxy as an ASP.NET Core service. It does
what `reference/appproxy` does:

    GET /measurements/api/v1/systems/{systemId}/dashboard

1. Finds the system's controller serial in master data (`serial,systemId` per
   line, `#` for comments). An unknown system is `404 unknown system`.
2. Asks the measurements API for `GET {PROXY_API}/v1/controllers/{serial}/statistics/latest`
   (5 s, at most 4 MiB read). No answer is `502 upstream unavailable`; a status
   other than 200 or a body that is not a list of last values is `502 upstream error`.
3. Marks each reading served, once, on the hop `hook:appproxy.served` as
   service `app-proxy`: by serial, message type and
   measurement time. While Hopwake watches the device, the mark carries the
   value served for that reading (`{"message_type", "measurement_time", "data"}`)
   as its payload; for other devices it is never built.
4. Answers `{"latest": [{"message_type", "measurement_time", "data"}], "systemId"}`.

## Settings

| Environment | Default |
| --- | --- |
| `PROXY_LISTEN` | `:8082` |
| `PROXY_API` | `http://localhost:8081` |
| `PROXY_MASTER` | `master-data.csv` |
| `HOPWAKE_OTLP_ENDPOINT` | unset: nothing is marked |
| `HOPWAKE_TENANT` | `reference` |
| `HOPWAKE_TIME_PRECISION`, `HOPWAKE_API` | as the .NET hook reads them |

## Build and run

From the repository root:

```sh
docker build -f reference/energy-storage/services/app-proxy/Dockerfile -t hopwake-energy-storage-app-proxy-dotnet .
```

In `reference/energy-storage/compose.yaml`, the `app-proxy` service builds from
this Dockerfile:

```yaml
    build: {context: ../.., dockerfile: reference/energy-storage/services/app-proxy/Dockerfile}
```

Locally:

```sh
PROXY_MASTER=../../master-data.csv dotnet run --project src/AppProxy
```

## Test

```sh
dotnet test
```

The tests cover master data, reading the API's answer and writing the app's,
marking once (with a fake and with the real hook against a local receiver),
and the endpoint's status codes against a stand-in API.
