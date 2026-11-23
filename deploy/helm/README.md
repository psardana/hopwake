# Install Hopwake on Kubernetes

The `hopwake` chart runs the store (ClickHouse, or your own), an OpenTelemetry Collector, the tap and the journey service with its view.

```bash
kubectl create namespace hopwake
kubectl create secret generic hopwake-secrets -n hopwake \
  --from-literal=machine-token="$(openssl rand -base64 32)" \
  --from-literal=session-key="$(openssl rand -base64 32)" \
  --from-literal=oidc-client-secret='<your provider client secret>' \
  --from-literal=clickhouse-admin-password="$(openssl rand -base64 24)" \
  --from-literal=clickhouse-collector-password="$(openssl rand -base64 24)" \
  --from-literal=clickhouse-journey-password="$(openssl rand -base64 24)"
helm install hopwake deploy/helm/hopwake -n hopwake -f my-values.yaml
```

`my-values.yaml` names the secret and holds your project:

```yaml
existingSecret: hopwake-secrets
publicURL: https://hopwake.example.org
oidc: {issuer: https://accounts.google.com, clientID: "<client id>"}
tap:
  mqtt: {url: "tcp://mosquitto.iot:1883", user: hopwake-read}
  kafka: {brokers: "kafka.iot:9092"}
journey:
  ingress: {enabled: true, className: nginx, host: hopwake.example.org, tls: [{secretName: hopwake-tls, hosts: [hopwake.example.org]}]}
config:
  rules: |
    # your rules file (docs/rules.md)
  access: |
    # who may see the project, and the SHA-256 of the machine token (docs/access.md)
```

Large rules, Protobuf descriptors or schemas go in a ConfigMap of your own (`config.existingConfigMap`), mounted at `/etc/hopwake/config`. Every value is described in [`hopwake/values.yaml`](hopwake/values.yaml).

Hooks in your services send their marks to `http://hopwake-collector.hopwake:4318` and read aliases and the capture list from `publicURL` (docs/hooks.md).

**A token per sender.** By default every hook sends the machine token, the tap's own. To give each service a token of its own, so one can be rotated or withdrawn without touching the others, name the services in `collector.senders`, put each token in the Secret as `sender-<name>`, and list each in the access file's tokens with its SHA-256:

```yaml
collector:
  senders: [store, readings-api]   # the Secret needs sender-store and sender-readings-api
```

**NATS, RabbitMQ and Pub/Sub.** Put the tap's NATS or RabbitMQ URL, password included, in the Secret as `nats-url` or `rabbitmq-url`, and set `tap.pubsub.project` for Pub/Sub. The tap's JetStream consumer and Pub/Sub subscriptions are named `<release>-tap`, so two releases never share one; their rights name it (docs/tap.md). Each replica reads a whole stream or topic, so keep `jetstream` and `pubsub` sources in a release whose tap has one replica.

**Files beside the rules.** Profiles, JSON Schemas and `.proto` files go in `config.files`, by their path from the rules file, folders included (`profiles/sensor.yaml`); the chart puts them back in their folders.

**Stores and OPC UA.** Put read-only connection strings for store sources in the Secret as `store-postgres`, `store-sqlserver`, `store-adx` or `store-bigquery`, and the tap's OPC UA password as `opcua-password`. For OPC UA sources that sign or encrypt, keep the tap's application certificate in a TLS Secret and name it in `tap.opcua.certSecret`; the servers' admins trust that certificate once.

**On GKE, with no key.** Set `tap.serviceAccount: {create: true}` and grant Google Cloud roles to the tap's Kubernetes service account directly (Workload Identity Federation for GKE), so it reads Pub/Sub and BigQuery with no key: the member is `principal://iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<project>.svc.id.goog/subject/ns/<namespace>/sa/<release>-tap`. Hooks outside the cluster in the same network, such as a Dataflow job's workers, reach the collector through an internal load balancer: `collector.service: {type: LoadBalancer, annotations: {networking.gke.io/load-balancer-type: Internal}}`. `scripts/cloud-gcp-dataflow.sh` does both on GKE Autopilot.
