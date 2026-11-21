# Install Hopwake with Docker Compose

This folder is everything Hopwake needs on one machine beside your pipeline: the store (ClickHouse), an OpenTelemetry Collector, the tap, and the journey service with its view. It pulls published images; nothing is built.

**Time:** about 20 minutes · **Needs:** Docker with Compose, 4 GB of memory, read-only credentials for your MQTT broker and Kafka, and an OpenID Connect provider for sign-in (Google, Entra ID, Keycloak, Auth0, …).

## 1. Settings

```bash
cp .env.example .env
```

Fill in `.env`: where people reach Hopwake, your sign-in provider, a machine token, three ClickHouse passwords, and your broker's and Kafka's addresses. Make each secret with `openssl rand -base64 32`. Every setting is explained in the file.

## 2. What to follow

Edit the three files in `config/`:

- `rules.yaml`: your project's name, a source for each topic to follow, and the route a reading should take. The [guides](../../docs/guides/README.md) show rules for several pipelines; the [rules reference](../../docs/rules.md) has every option.
- `access.yaml`: who may view and watch the project, and the SHA-256 of your machine token: `printf %s "$HOPWAKE_MACHINE_TOKEN" | shasum -a 256`.
- `fleet.txt`: the devices that should report, one per line (optional).

Protobuf descriptors go in `config/protos/`, JSON Schemas in `config/schemas/`, device kinds in `config/profiles/`, certificates in `config/certs/`.

## 3. Start it

```bash
docker compose up -d
docker compose logs -f tap        # "mqtt: watching …", "kafka: watching …"
```

Open `HOPWAKE_PUBLIC_URL`, sign in, and within a minute the fleet page lists your devices. Put HTTPS in front of port 8090 (a reverse proxy or your platform's load balancer); sign-in cookies are marked secure when the public URL is `https://`.

## 4. Mark the hops no tap can see

In each service that stores or serves readings, add a hook ([docs/hooks.md](../../docs/hooks.md)) with:

```
HOPWAKE_TENANT=<the tenant in rules.yaml>
HOPWAKE_OTLP_ENDPOINT=http://<this machine>:4318
HOPWAKE_API=<HOPWAKE_PUBLIC_URL>/p/<tenant>     # for aliases and payload samples
HOPWAKE_TOKEN=<HOPWAKE_MACHINE_TOKEN>
```

and a `kind: hook` source plus a route step for each such hop in `rules.yaml`.

## Upgrade

Set `HOPWAKE_VERSION` in `.env`, then `docker compose pull && docker compose up -d`. The store keeps its data in the `clickhouse` volume.

## Stop and remove

```bash
docker compose down        # keeps the data
docker compose down -v     # removes it too
```
