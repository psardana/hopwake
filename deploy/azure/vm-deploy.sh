#!/bin/bash
# Runs on the Azure data VM, sent by scripts/azure-live.sh with
# az vm run-command:
#
#   vm-deploy.sh <registry> <tag> <vault> <public url> <name>
#
# Fetches the files image for <tag>, writes each stack's environment from the
# Key Vault (root-only files, never in an image), then pulls and starts the
# Azure IoT Hub project, the mqtt-kafka project and Hopwake's data side,
# in that order (Hopwake joins the projects' networks).
set -euo pipefail
REGISTRY=$1 TAG=$2 VAULT=$3 PUBLIC_URL=$4 NAME=$5
DATA_IP=10.40.1.4
ROOT=/opt/hopwake

cloud-init status --wait >/dev/null 2>&1 || true
hopwake-registry-login "$REGISTRY"

docker pull -q "$REGISTRY/hopwake-files:$TAG" >/dev/null
rm -rf "$ROOT/repo.new" && mkdir -p "$ROOT/repo.new"
id=$(docker create "$REGISTRY/hopwake-files:$TAG")
docker cp "$id:/files/." "$ROOT/repo.new"
docker rm "$id" >/dev/null
rm -rf "$ROOT/repo.old"
[ -d "$ROOT/repo" ] && mv "$ROOT/repo" "$ROOT/repo.old"
mv "$ROOT/repo.new" "$ROOT/repo"

s() { hopwake-secret "$VAULT" "$1"; }
umask 077
# Single quotes: compose takes these values literally.
cat > "$ROOT/azure.env" <<EOF
REGISTRY='$REGISTRY'
TAG='$TAG'
IOTHUB_HOST='$NAME.azure-devices.net'
IOTHUB_GROUP_KEY='$(s iothub-group-key)'
EVENTHUBS_KAFKA='$NAME.servicebus.windows.net:9093'
EVENTHUBS_CONNECTION_STRING='$(s eventhubs-listen)'
HOPWAKE_HOOK_TOKEN='$(s hook-token-azure)'
HOPWAKE_API='$PUBLIC_URL/p/azure'
EOF
cat > "$ROOT/mqtt-kafka.env" <<EOF
REGISTRY='$REGISTRY'
TAG='$TAG'
DATA_IP='$DATA_IP'
HOPWAKE_HOOK_TOKEN='$(s hook-token-mqtt-kafka)'
HOPWAKE_OTLP_ENDPOINT='http://collector:4328'
HOPWAKE_API='$PUBLIC_URL/p/mqtt-kafka'
OTEL_HEADERS='Authorization=Bearer%20$(s hook-token-mqtt-kafka)'
# Standing faults, so the view always has something to explain (README.md).
FAULT_AFTER='150s'
BRIDGE_FAULT_DROP_DEVICES='SN00000042'
SERIES_FAULT_SKIP_ASSETS='100046'
EOF
cat > "$ROOT/hopwake.env" <<EOF
REGISTRY='$REGISTRY'
TAG='$TAG'
DATA_IP='$DATA_IP'
PUBLIC_URL='$PUBLIC_URL'
CLICKHOUSE_ADMIN_PASSWORD='$(s clickhouse-admin-password)'
CLICKHOUSE_COLLECTOR_PASSWORD='$(s clickhouse-collector-password)'
CLICKHOUSE_JOURNEY_PASSWORD='$(s clickhouse-journey-password)'
TAP_TOKEN_AZURE='$(s tap-token-azure)'
HOOK_TOKEN_AZURE='$(s hook-token-azure)'
TAP_TOKEN_ENERGY='$(s tap-token-mqtt-kafka)'
HOOK_TOKEN_ENERGY='$(s hook-token-mqtt-kafka)'
EVENTHUBS_KAFKA='$NAME.servicebus.windows.net:9093'
EVENTHUBS_LISTEN='$(s eventhubs-listen)'
IOTHUB_BUILTIN_READ='$(s iothub-builtin-read)'
EOF

cd "$ROOT/repo"
stack() { # stack <env file> <compose files...>
  local env=$1; shift
  docker compose --env-file "$env" "$@" pull -q
  docker compose --env-file "$env" "$@" up -d --no-build --remove-orphans
}
stack "$ROOT/azure.env" -f reference/azure/cloud.compose.yaml -f deploy/azure/images.azure.yaml
stack "$ROOT/mqtt-kafka.env" -f reference/mqtt-kafka/compose.yaml -f deploy/azure/images.mqtt-kafka.yaml
stack "$ROOT/hopwake.env" -f deploy/azure/vm.compose.yaml
# Grants added since the store was first set up: its init script runs only
# on an empty volume. Each is safe to repeat.
for i in $(seq 1 30); do
  docker compose --env-file "$ROOT/hopwake.env" -f deploy/azure/vm.compose.yaml exec -T clickhouse \
    sh -c 'clickhouse-client --user hopwake --password "$CLICKHOUSE_PASSWORD" -q "GRANT SELECT(database, table, bytes_on_disk, rows, active) ON system.parts TO hopwake_journey"' && break
  sleep 5
done

docker image prune -af --filter until=72h >/dev/null
docker compose ls
echo "deployed $TAG"
