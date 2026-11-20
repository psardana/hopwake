# portal-backend

Stands in for the partner portal's monitoring backend in the
energy-storage pipeline. It does what `reference/portalbackend` does, in Node 24 with no
dependencies and no build step:

    GET /api/portal/monitoring/{systemId}/power?minutes=5

It asks the measurements API for `/v1/systems/{systemId}/measurements/raw`
and answers with each reading's `time`, `consumptionKwh`, `generationKwh`
and `batteryPercent`. When the measurements API cannot be reached, or answers
with anything but 200 and a time series, it answers 502.

Each reading it serves is marked `hook:portal.served` once, by its system ID
alias, through Hopwake's Node hook (service name `portal-backend`).
A reading whose system ID Hopwake has not learned yet is tried again on the
next request. While someone watches the system's device in Hopwake, the mark
carries the item served for that reading (`time`, `consumptionKwh`,
`generationKwh`, `batteryPercent`) as its payload sample; for other devices
the item is not built for the mark at all.

## Settings

| Environment | Flag | Default |
| --- | --- | --- |
| `PORTAL_LISTEN` | `-listen` | `:8083` |
| `PORTAL_API` | `-api` | `http://localhost:8081` |
| `PORTAL_SERIES_TYPE` | `-series-type` | none |
| `HOPWAKE_OTLP_ENDPOINT` | | unset: nothing is marked |
| `HOPWAKE_TENANT` | | `reference` |
| `HOPWAKE_API` | | unset: no alias is known, nothing is marked |
| `HOPWAKE_TOKEN` | | unset: no token is sent |
| `HOPWAKE_TIME_PRECISION` | | the time as given |

## Files

- `server.ts`: the HTTP server, the call to the measurement API, marking.
- `portal.ts`: routing, reading the time series and writing the answer,
  marking once; no I/O.
- `hopwake-hook.ts`: a link to `pkg/hook/node/hopwake-hook.ts`. The image
  copies the file itself.

## Running

From the repository root:

```sh
node --experimental-strip-types --test reference/energy-storage/services/portal-backend/portal.test.ts

docker build -f reference/energy-storage/services/portal-backend/Dockerfile -t hopwake-energy-storage-portal-node .
```

The `portal-backend` service in `reference/energy-storage/compose.yaml`
builds from this Dockerfile.
