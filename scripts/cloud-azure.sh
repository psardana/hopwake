#!/usr/bin/env bash
# Runs the Azure IoT Hub pipeline (reference/azure) against real Azure, once:
#
#   scripts/cloud-azure.sh up     creates the resource group, the hub, the namespace and the devices
#   scripts/cloud-azure.sh run    runs devices, function and Hopwake locally against them, then the shared checks
#   scripts/cloud-azure.sh down   deletes the resource group, and with it everything up created
#
# Everything lives in one resource group, AZURE_GROUP (default hopwake-sandbox)
# in AZURE_LOCATION (default germanywestcentral), tagged app=hopwake (HOPWAKE_TAG
# changes the value), from reference/azure/cloud.json:
#   - an S1 IoT hub with two routes: telemetry, delivering every device message
#     to the event hub of that name, and builtin, keeping them in the hub's own
#     built-in endpoint, which Hopwake reads over AMQP in its own consumer group
#     with a policy that has ServiceConnect only (hopwake-read)
#   - a Standard Event Hubs namespace (Kafka needs Standard) with those two
#     event hubs, a send-only rule for the hub and a listen-only rule for the
#     tap and the function
#   - devices dev-00000 to dev-00009, each with a key derived from a group key
#
# IoT Hub is no broker a tap can subscribe to, so the first hop Hopwake sees
# is the built-in endpoint: what the hub received. Faults, FAULT_AFTER (default
# 120 s) after run starts: the telemetry route is narrowed so dev-00003's
# messages no longer reach its event hub, and the function drops dev-00004's.
# A run sends about 3,000 messages. The hub is billed by the day (S1, about
# 0.83 US dollars a day) and the namespace by the hour (about 3 cents). Keys and names live in
# HOPWAKE_CLOUD_DIR (default $TMPDIR/hopwake-azure).
set -euo pipefail
cd "$(dirname "$0")/.."
GROUP=${AZURE_GROUP:-hopwake-sandbox} LOCATION=${AZURE_LOCATION:-germanywestcentral} TAG=${HOPWAKE_TAG:-hopwake}
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-azure}
FAULT_AFTER=${FAULT_AFTER:-120s} DEVICES=${DEVICES:-10}

deploy() { # deploy [stopDevice]
  az deployment group create -g "$GROUP" -n hopwake --template-file reference/azure/cloud.json \
    --parameters name="$(cat "$STATE/name")" tag="$TAG" stopDevice="${1:-}" --query properties.provisioningState -o tsv
}

up() {
  mkdir -p "$STATE"; chmod 700 "$STATE"
  [ -f "$STATE/name" ] || echo "hopwake-$(openssl rand -hex 3)" > "$STATE/name"
  [ -f "$STATE/group.key" ] || openssl rand -base64 32 > "$STATE/group.key"
  chmod 600 "$STATE/group.key"
  local name; name=$(cat "$STATE/name")
  echo "resource group $GROUP, hub and namespace $name"
  az group create -n "$GROUP" -l "$LOCATION" --tags "app=$TAG" --query properties.provisioningState -o tsv
  deploy
  az eventhubs namespace authorization-rule keys list -g "$GROUP" --namespace-name "$name" --authorization-rule-name hopwake-listen \
    --query primaryConnectionString -o tsv > "$STATE/listen"
  chmod 600 "$STATE/listen"
  az iot hub policy show --hub-name "$name" -g "$GROUP" -n hopwake-read -o none 2>/dev/null ||
    az iot hub policy create --hub-name "$name" -g "$GROUP" -n hopwake-read --permissions ServiceConnect -o none
  printf 'Endpoint=%s;SharedAccessKeyName=hopwake-read;SharedAccessKey=%s;EntityPath=%s' \
    "$(az iot hub show -n "$name" -g "$GROUP" --query properties.eventHubEndpoints.events.endpoint -o tsv)" \
    "$(az iot hub policy show --hub-name "$name" -g "$GROUP" -n hopwake-read --query primaryKey -o tsv)" \
    "$(az iot hub show -n "$name" -g "$GROUP" --query properties.eventHubEndpoints.events.path -o tsv)" > "$STATE/builtin"
  chmod 600 "$STATE/builtin"
  echo "devices"
  local owner; owner=$(az iot hub policy show -g "$GROUP" --hub-name "$name" -n iothubowner --query primaryKey -o tsv)
  OWNER_KEY=$owner GROUP_KEY=$(cat "$STATE/group.key") HOST="$name.azure-devices.net" DEVICES=$DEVICES python3 scripts/iothub-devices.py
}

run() {
  local name listen; name=$(cat "$STATE/name"); listen=$(cat "$STATE/listen")
  IOTHUB_GROUP_KEY=$(cat "$STATE/group.key")
  export IOTHUB_HOST="$name.azure-devices.net" IOTHUB_GROUP_KEY EVENTHUBS_KAFKA="$name.servicebus.windows.net:9093" \
    EVENTHUBS_CONNECTION_STRING=$listen FAULT_AFTER DEVICES
  docker compose -f reference/azure/cloud.compose.yaml up -d --build
  local started=$SECONDS
  HOPWAKE_RULES=../reference/azure/cloud-rules.yaml HOPWAKE_FLEET=../reference/azure/fleet.txt \
    HOPWAKE_NETWORK=hopwake-azure-cloud_default TAP_KAFKA=$EVENTHUBS_KAFKA TAP_KAFKA_TLS=true TAP_KAFKA_MAX_VERSION=2.4 TAP_KAFKA_SASL=PLAIN \
    TAP_KAFKA_USER='$ConnectionString' TAP_KAFKA_PASSWORD=$listen TAP_MQTT= \
    TAP_EVENTHUB="$(cat "$STATE/builtin")" TAP_EVENTHUB_GROUP=hopwake \
    docker compose -f deploy/compose.yaml up -d --build
  local fault=${FAULT_AFTER%s}
  sleep $(( fault - (SECONDS - started) > 0 ? fault - (SECONDS - started) : 0 ))
  echo "fault: the telemetry route no longer delivers dev-00003's messages"
  deploy dev-00003
  sleep 90
  CHECK_WAIT=${CHECK_WAIT:-240} scripts/check-scenario.sh reference/azure/cloud-checks.env
}

down() {
  docker compose -f deploy/compose.yaml down 2>/dev/null || true
  IOTHUB_HOST=x IOTHUB_GROUP_KEY=x EVENTHUBS_KAFKA=x EVENTHUBS_CONNECTION_STRING=x \
    docker compose -f reference/azure/cloud.compose.yaml down 2>/dev/null || true
  if [ "$(az group exists -n "$GROUP")" = true ]; then
    # Only ever the group this script made: refuse one without its tag.
    [ "$(az group show -n "$GROUP" --query tags.app -o tsv)" = "$TAG" ] || { echo "$GROUP is not tagged app=$TAG; not deleting it"; exit 1; }
    az group delete -n "$GROUP" --yes
  fi
  rm -rf "$STATE"
  echo "groups left with app=$TAG: $(az group list --tag "app=$TAG" --query '[].name' -o tsv)"
}

case ${1:-} in
  up) up ;;
  run) run ;;
  down) down ;;
  *) echo "usage: $0 up|run|down"; exit 2 ;;
esac
