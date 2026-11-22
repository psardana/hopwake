# Hopwake on Azure

One deployment of Hopwake on Azure watches two pipelines as two projects
(ADR 0033): the Azure IoT Hub pipeline (`/p/azure/`) and the energy-storage
pipeline (`/p/energy-storage/`). People open it at Azure's default address and
sign in with Google; nothing that holds data is reachable from the internet.

## What runs where

| Where | What |
| --- | --- |
| Container App `hopwake` | The journey service with both projects; HTTPS at `https://hopwake.<environment's default domain>` |
| VM `hopwake-data` (D2ps v6, Arm, 8 GiB) | ClickHouse, the collector (one receiver per project), a tap per project, the energy-storage pipeline, the IoT Hub device simulators and the store function, each stack with `docker compose` |
| IoT Hub (B1) and Event Hubs (Standard) | The Azure project's managed services: the pipeline's `telemetry` route, and a route keeping every message in the hub's built-in endpoint, which the tap reads over AMQP (ADR 0031) |
| Key Vault | Every secret: tokens, passwords, the session key, the Google client, the access file |
| Container Registry (Basic) | The images, and a files image with the VM's compose and configuration files |

All of it is one resource group, `hopwake-live`, in Germany West Central,
tagged `app=hopwake`. It runs while someone uses it and is stopped otherwise
(`start` and `stop` below).

## Running and stopped

| | Billed | At list prices |
| --- | --- | --- |
| Stopped | The IoT hub ($10.00 a month), the Event Hubs throughput unit ($21.90), the VM's disk ($11.23), its public IP ($3.65) and the registry ($5.37) | about $52 a month |
| Running | The same, and the VM ($0.084 an hour) and the app (free for its first 200 hours a month, then $0.027 an hour) | about 8 cents more an hour |

Running all month would be about $128 (ADR 0033 has the line items). A
smaller VM saves little: the stacks use about 3.4 GiB of the VM's 8 GiB, so
the 4 GiB sizes are too small, and an 8 GiB burstable one costs $5 a month
less while running. A Standard SSD costs less to keep but bills each disk
operation, and ClickHouse writes about 80 times a second while running, so it
would cost more.

While stopped, the VM is deallocated and the app may scale to zero; the first
request after that waits a few seconds for it, and the pages show no data.
The devices run on the VM, so no readings flow while stopped and the hub and
the event hub stay idle. After a start, each view shows the stopped time as a
gap.

The VM accepts nothing from the internet. Only the Container Apps subnet may
reach ClickHouse's native port. It is managed with `az vm run-command`, so it
has no SSH port. The app and the VM read their secrets from the vault with
their managed identities and pull images the same way.

## Commands

`scripts/azure-live.sh`, with the Azure CLI signed in:

| Command | Does |
| --- | --- |
| `HOPWAKE_OWNER=<google e-mail> scripts/azure-live.sh up` | Creates or updates everything, makes the secrets once, registers the devices, builds and pushes the images, and starts it all. `HOPWAKE_OWNER` is needed the first time only; it is kept in the vault, nowhere else |
| `scripts/azure-live.sh deploy` | After a change: builds and pushes the images under a new tag, rolls the Container App to a new revision, and restarts the VM's stacks on the new images and files. A stopped deployment is started for this and stopped again |
| `scripts/azure-live.sh start` | Starts the VM, keeps the app up, and starts the VM's stacks on the images the app runs (about three minutes) |
| `scripts/azure-live.sh stop` | Deallocates the VM and lets the app scale to zero |
| `scripts/azure-live.sh google` | Asks for the Google OAuth client's ID and secret, stores them in the vault, and starts a new revision |
| `scripts/azure-live.sh checks` | Runs both projects' shared checks against the cloud with the checks token (running only) |
| `scripts/azure-live.sh status` | Running or stopped; the app's revision, image and fewest replicas; while running, the VM's containers, load and disk |
| `scripts/azure-live.sh cost` | This month's cost of the group so far, by meter |
| `scripts/azure-live.sh down` | Deletes the group and purges its vault |

Images for the VM are built for `linux/arm64` (native on Apple silicon); the
journey service's for `linux/amd64`, cross-compiled.

## Signing in with Google

1. In a Google Cloud project, open *APIs & Services → Credentials → Create
   credentials → OAuth client ID*. Choose *Web application*.
2. Under *Authorized redirect URIs* add `https://hopwake.<default domain>/auth/callback`
   (`up` prints it).
3. If the project's consent screen is new, set it to *External*, with the
   owner's address as a test user; the app asks only for `openid`, `email` and
   `profile`.
4. Run `scripts/azure-live.sh google` and paste the client's ID and secret.

The access file in the vault gives the owner viewer and watcher rights in both
projects; anyone else who signs in is refused.

## Standing faults

So the view always has something to explain, both pipelines run with faults
on, from a few minutes after each deploy:

| Project | Device | Fault |
| --- | --- | --- |
| azure | `dev-00003` | The pipeline's telemetry route no longer delivers its messages |
| azure | `dev-00004` | The store function drops its readings |
| energy-storage | `EMS0000042` | The bridge drops its messages |
| energy-storage | `EMS0000046` (system 100046) | The time-series ingest skips it |
| energy-storage | `EMS0000041`, `43`, `44`, `45`, `36` | The controllers' own faults (reference/energy-storage/README.md) |
