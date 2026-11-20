#!/bin/bash
# Runs on the Azure data VM, sent by scripts/azure-live.sh with
# az vm run-command (ADR 0033):
#
#   vm-deploy.sh <registry> <tag> <vault> <public url> <name>
#
# Fetches the files image for <tag>, writes each stack's environment from the
# Key Vault (root-only files, never in an image), then pulls and starts the
# Azure IoT Hub project, the energy-storage project and Hopwake's data side,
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
EOF
cat > "$ROOT/energy-storage.env" <<EOF
REGISTRY='$REGISTRY'
TAG='$TAG'
HOPWAKE_HOOK_TOKEN='$(s hook-token-energy-storage)'
HOPWAKE_OTLP_ENDPOINT='http://collector:4328'
HOPWAKE_API='$PUBLIC_URL/p/energy-storage'
OTEL_HEADERS='Authorization=Bearer%20$(s hook-token-energy-storage)'
# Standing faults, so the view always has something to explain (README.md).
FAULT_AFTER='150s'
BRIDGE_FAULT_DROP_DEVICES='EMS0000042'
TSDB_FAULT_SKIP_SYSTEMS='100046'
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
TAP_TOKEN_ENERGY='$(s tap-token-energy-storage)'
HOOK_TOKEN_ENERGY='$(s hook-token-energy-storage)'
EVENTHUBS_KAFKA='$NAME.servicebus.windows.net:9093'
EVENTHUBS_LISTEN='$(s eventhubs-listen)'
TAP_TOKEN_AZURE_BUILTIN='$(s tap-token-azure-builtin)'
IOTHUB_BUILTIN_READ='$(s iothub-builtin-read)'
EOF

cd "$ROOT/repo"
stack() { # stack <env file> <compose files...>
  local env=$1; shift
  docker compose --env-file "$env" "$@" pull -q
  docker compose --env-file "$env" "$@" up -d --no-build --remove-orphans
}
stack "$ROOT/azure.env" -f reference/azure/cloud.compose.yaml -f deploy/azure/images.azure.yaml
stack "$ROOT/energy-storage.env" -f reference/energy-storage/compose.yaml -f deploy/azure/images.energy-storage.yaml
stack "$ROOT/hopwake.env" -f deploy/azure/vm.compose.yaml

docker image prune -af --filter until=72h >/dev/null
docker compose ls
echo "deployed $TAG"
