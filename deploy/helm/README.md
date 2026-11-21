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

Hooks in your services send their marks to `http://hopwake-collector.hopwake:4318` with the machine token, and read aliases and the capture list from `publicURL` (docs/hooks.md).
