#!/usr/bin/env bash
# Hopwake on Azure (ADR 0033): the journey service as a Container
# App at Azure's default address, a data VM with ClickHouse, the collector,
# the taps and both projects' pipelines, the Azure IoT Hub project's hub and
# Event Hubs namespace, a registry and a Key Vault, all in one resource group
# tagged app=hopwake, from deploy/azure/live.bicep.
#
#   scripts/azure-live.sh up        create or update everything, then deploy
#   scripts/azure-live.sh infra     only the resources, secrets and devices (no images)
#   scripts/azure-live.sh deploy    build and push the images, then roll the app and the VM onto them
#                                   (a stopped deployment is started for it, and stopped again)
#   scripts/azure-live.sh start     start the VM and its stacks, and keep the app up
#   scripts/azure-live.sh stop      stop the VM (deallocated: no compute billed) and let the app scale to zero
#   scripts/azure-live.sh google    store the Google OAuth client's ID and secret (asked for, never echoed)
#   scripts/azure-live.sh checks    run the shared checks of both projects against the cloud
#   scripts/azure-live.sh cost      this month's cost of the group so far, by meter
#   scripts/azure-live.sh status    running or stopped, what runs on the VM, and the app's revision
#   scripts/azure-live.sh down      delete the group (and purge its vault)
#
# The first `up` needs HOPWAKE_OWNER, the Google e-mail that gets full access;
# it is kept only in the vault (in the access file), never in a file here.
# Every secret is made here once and kept in the vault; the app and the VM
# read their own with their managed identities.
set -euo pipefail
cd "$(dirname "$0")/.."
GROUP=${AZURE_LIVE_GROUP:-hopwake-live} LOCATION=${AZURE_LOCATION:-germanywestcentral} TAG_APP=hopwake
DEVICES=${DEVICES:-10}

name() { az group show -n "$GROUP" --query 'tags."hopwake-name"' -o tsv; }
out() { az deployment group show -g "$GROUP" -n live --query "properties.outputs.$1.value" -o tsv; }
power() { az vm get-instance-view -g "$GROUP" -n hopwake-data --query "instanceView.statuses[?starts_with(code, 'PowerState/')].code | [0]" -o tsv 2>/dev/null | sed 's|PowerState/||'; }
stopped() { [ "$(power)" = deallocated ]; }

bicep() { # bicep <withApp> [journey image]
  local key; key=$(mktemp -d)
  # The VM wants a key; no port is open for it, and the private half is thrown
  # away. An existing VM keeps the one it has (Azure refuses a change).
  if ! az vm show -g "$GROUP" -n hopwake-data --query 'osProfile.linuxConfiguration.ssh.publicKeys[0].keyData' -o tsv > "$key/k.pub" 2>/dev/null; then
    rm -f "$key/k.pub"; ssh-keygen -q -t ed25519 -N '' -C hopwake-data -f "$key/k"
  fi
  az deployment group create -g "$GROUP" -n live --template-file deploy/azure/live.bicep \
    --parameters name="$(name)" tag=$TAG_APP withApp="$1" deployerObjectId="$(az ad signed-in-user show --query id -o tsv)" \
      sshPublicKey="$(cat "$key/k.pub")" ${2:+journeyImage=$2} appMinReplicas="$(stopped && echo 0 || echo 1)" \
    --query properties.provisioningState -o tsv
  rm -rf "$key"
}

# --- secrets ------------------------------------------------------------------

has() { az keyvault secret show --vault-name "$VAULT" -n "$1" --query id -o tsv >/dev/null 2>&1; }
put() { az keyvault secret set --vault-name "$VAULT" -n "$1" --file /dev/stdin -o none; } # value on stdin, never on a command line
get() { az keyvault secret show --vault-name "$VAULT" -n "$1" --query value -o tsv; }
sum() { printf %s "$1" | shasum -a 256 | cut -d' ' -f1; }

secrets() {
  VAULT=$(out vault)
  # The deployer's right to set secrets can take a minute to reach the vault.
  for _ in $(seq 30); do az keyvault secret list --vault-name "$VAULT" -o none 2>/dev/null && break; sleep 10; done
  local k
  for k in clickhouse-admin-password clickhouse-collector-password clickhouse-journey-password \
           tap-token-azure hook-token-azure tap-token-energy-storage hook-token-energy-storage checks-token \
           session-key iothub-group-key; do
    has "$k" || openssl rand -base64 32 | tr -d '\n' | put "$k"
  done
  has oidc-client-id || printf unset | put oidc-client-id
  has oidc-client-secret || printf unset | put oidc-client-secret
  az eventhubs namespace authorization-rule keys list -g "$GROUP" --namespace-name "$(name)" --authorization-rule-name hopwake-listen \
    --query primaryConnectionString -o tsv | tr -d '\n' | put eventhubs-listen
  # The built-in endpoint reads only with a ServiceConnect policy (ADR 0031):
  # Hopwake gets one of its own, with that right alone, never iothubowner.
  local n; n=$(name)
  az iot hub policy show --hub-name "$n" -g "$GROUP" -n hopwake-read -o none 2>/dev/null ||
    az iot hub policy create --hub-name "$n" -g "$GROUP" -n hopwake-read --permissions ServiceConnect -o none
  local ep path key
  ep=$(az iot hub show -n "$n" -g "$GROUP" --query properties.eventHubEndpoints.events.endpoint -o tsv)
  path=$(az iot hub show -n "$n" -g "$GROUP" --query properties.eventHubEndpoints.events.path -o tsv)
  key=$(az iot hub policy show --hub-name "$n" -g "$GROUP" -n hopwake-read --query primaryKey -o tsv)
  printf 'Endpoint=%s;SharedAccessKeyName=hopwake-read;SharedAccessKey=%s;EntityPath=%s' "$ep" "$key" "$path" | put iothub-builtin-read
  if ! has owner; then
    [ -n "${HOPWAKE_OWNER:-}" ] || { echo "set HOPWAKE_OWNER to the Google e-mail that gets full access"; exit 2; }
    printf %s "$HOPWAKE_OWNER" | put owner
  fi
  local owner; owner=$(get owner)
  cat <<EOF | put access-yaml
# Who may do what in Hopwake on Azure (ADR 0032, 0033). Made by
# scripts/azure-live.sh; lives only in the Key Vault.
projects:
  azure: {viewers: ["user:$owner"], watchers: ["user:$owner"]}
  energy-storage: {viewers: ["user:$owner"], watchers: ["user:$owner"]}
tokens:
  - {name: tap-azure, projects: [azure], roles: [writer, tap], sha256: "$(sum "$(get tap-token-azure)")"}
  - {name: hooks-azure, projects: [azure], roles: [writer, tap], sha256: "$(sum "$(get hook-token-azure)")"}
  - {name: tap-energy-storage, projects: [energy-storage], roles: [writer, tap], sha256: "$(sum "$(get tap-token-energy-storage)")"}
  - {name: hooks-energy-storage, projects: [energy-storage], roles: [writer, tap], sha256: "$(sum "$(get hook-token-energy-storage)")"}
  - {name: checks, projects: [azure, energy-storage], roles: [viewer, watcher], sha256: "$(sum "$(get checks-token)")"}
EOF
  echo "secrets in $VAULT"
}

devices() {
  local n owner; n=$(name)
  owner=$(az iot hub policy show -g "$GROUP" --hub-name "$n" -n iothubowner --query primaryKey -o tsv)
  VAULT=$(out vault)
  OWNER_KEY=$owner GROUP_KEY=$(get iothub-group-key) HOST="$n.azure-devices.net" DEVICES=$DEVICES python3 scripts/iothub-devices.py
}

# --- images and rollout ---------------------------------------------------------

images() { # images <tag>: build and push everything; the VM is Arm, Container Apps amd64
  local reg; reg=$(out registry)
  az acr login -n "${reg%%.*}" >/dev/null
  docker buildx build -q --platform linux/amd64 -f deploy/azure/journey.Dockerfile -t "$reg/hopwake-journey:$1" --push .
  docker buildx build -q --platform linux/arm64 -f deploy/go.Dockerfile --build-arg CMD=tap -t "$reg/hopwake-tap:$1" --push .
  docker buildx build -q --platform linux/arm64 -f deploy/azure/files.Dockerfile -t "$reg/hopwake-files:$1" --push .
  # The projects' own programs: their compose files, with image names from
  # deploy/azure/images.*.yaml. Build-time placeholders for variables the
  # compose files insist on.
  export REGISTRY=$reg TAG=$1 DOCKER_DEFAULT_PLATFORM=linux/arm64
  IOTHUB_HOST=x IOTHUB_GROUP_KEY=x EVENTHUBS_KAFKA=x EVENTHUBS_CONNECTION_STRING=x \
    docker compose -f reference/azure/cloud.compose.yaml -f deploy/azure/images.azure.yaml build -q
  IOTHUB_HOST=x IOTHUB_GROUP_KEY=x EVENTHUBS_KAFKA=x EVENTHUBS_CONNECTION_STRING=x \
    docker compose -f reference/azure/cloud.compose.yaml -f deploy/azure/images.azure.yaml push -q
  DATA_IP=127.0.0.1 docker compose -f reference/energy-storage/compose.yaml -f deploy/azure/images.energy-storage.yaml build -q
  DATA_IP=127.0.0.1 docker compose -f reference/energy-storage/compose.yaml -f deploy/azure/images.energy-storage.yaml push -q --ignore-push-failures
  unset DOCKER_DEFAULT_PLATFORM
}

vm() { # vm <tag>
  az vm run-command invoke -g "$GROUP" -n hopwake-data --command-id RunShellScript \
    --scripts @deploy/azure/vm-deploy.sh --parameters "$(out registry)" "$1" "$(out vault)" "$(out publicUrl)" "$(name)" \
    --query 'value[0].message' -o tsv | tail -25
}

app() { # app <tag>: a new revision on the new image (it also reloads the vault's secrets)
  az containerapp update -g "$GROUP" -n hopwake --image "$(out registry)/hopwake-journey:$1" \
    --set-env-vars "HOPWAKE_REVISION=$1" --query properties.latestRevisionName -o tsv
}

newtag() { echo "$(date -u +%Y%m%d%H%M%S)-$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . 2>/dev/null || echo -dirty)"; }

infra() { # the resources, secrets and devices, without images or the app's first start
  az provider register -n Microsoft.App --wait -o none
  if [ "$(az group exists -n "$GROUP")" = false ]; then
    az group create -n "$GROUP" -l "$LOCATION" --tags "app=$TAG_APP" "hopwake-name=hopwake-$(openssl rand -hex 3)" -o none
  fi
  # An app that exists keeps the image it runs; the first run has none yet.
  local image=""
  image=$(az containerapp show -g "$GROUP" -n hopwake --query 'properties.template.containers[0].image' -o tsv 2>/dev/null || true)
  if [ -n "$image" ]; then bicep true "$image"; else bicep false; fi
  secrets
  devices
  echo "Hopwake will be at $(out publicUrl); Google redirect URI: $(out publicUrl)/auth/callback"
}

up() {
  [ "$(az group exists -n "$GROUP")" = false ] || ! stopped || az vm start -g "$GROUP" -n hopwake-data -o none
  infra
  local tag; tag=$(newtag)
  images "$tag"
  bicep true "$(out registry)/hopwake-journey:$tag"
  app "$tag"
  vm "$tag"
  echo
  echo "Hopwake: $(out publicUrl)"
  echo "Google redirect URI: $(out publicUrl)/auth/callback"
}

deploy() {
  local tag was_stopped=""; tag=$(newtag)
  stopped && was_stopped=1
  images "$tag"
  app "$tag"
  # The VM takes its new images only while it runs; a stopped deployment is
  # started for that and stopped again, so it stays as it was found.
  [ -z "$was_stopped" ] || az vm start -g "$GROUP" -n hopwake-data -o none
  vm "$tag"
  [ -z "$was_stopped" ] || az vm deallocate -g "$GROUP" -n hopwake-data -o none
  echo "deployed $tag at $(out publicUrl)${was_stopped:+ (stopped again: scripts/azure-live.sh start runs it)}"
}

scale() { # scale <min replicas>: 1 keeps the app up; 0 lets it scale to zero when nobody calls it
  az containerapp update -g "$GROUP" -n hopwake --min-replicas "$1" --max-replicas 1 -o none
}

start() {
  az vm start -g "$GROUP" -n hopwake-data -o none
  scale 1
  # The stacks again, on the images the app runs now (also after a deploy
  # made while stopped): the pipelines' containers restart only on failure,
  # so a boot alone leaves them down.
  local image; image=$(az containerapp show -g "$GROUP" -n hopwake --query 'properties.template.containers[0].image' -o tsv)
  vm "${image##*:}"
  echo "running at $(out publicUrl)"
}

stop() {
  scale 0
  az vm deallocate -g "$GROUP" -n hopwake-data -o none
  echo "stopped: the VM is deallocated and the app scales to zero; the hub, the namespace, the disk, the IP and the registry are still billed"
}

google() {
  VAULT=$(out vault)
  local id secret
  read -r -p "Google OAuth client ID: " id
  read -r -s -p "Google OAuth client secret: " secret; echo
  printf %s "$id" | put oidc-client-id
  printf %s "$secret" | put oidc-client-secret
  reload
}

reload() { # a new revision on the same image, so the app reads the vault's secrets again
  local image; image=$(az containerapp show -g "$GROUP" -n hopwake --query 'properties.template.containers[0].image' -o tsv)
  case $image in *-google*) image=${image%%-google*} ;; esac # repairs revisions an earlier version of this step broke
  az containerapp update -g "$GROUP" -n hopwake --image "$image" \
    --set-env-vars "HOPWAKE_REVISION=${image##*:}-$(date -u +%H%M%S)" --query properties.latestRevisionName -o tsv
}

checks() {
  ! stopped || { echo "stopped: scripts/azure-live.sh start first"; exit 1; }
  VAULT=$(out vault)
  local token url; token=$(get checks-token) url=$(out publicUrl)
  HOPWAKE_CHECKS_TOKEN=$token API=$url/p/azure scripts/check-scenario.sh reference/azure/cloud-checks.env
  HOPWAKE_CHECKS_TOKEN=$token API=$url/p/energy-storage scripts/check-scenario.sh reference/energy-storage/checks.env
}

cost() {
  local sub; sub=$(az account show --query id -o tsv)
  az rest --method post \
    --url "https://management.azure.com/subscriptions/$sub/resourceGroups/$GROUP/providers/Microsoft.CostManagement/query?api-version=2023-11-01" \
    --body '{"type":"ActualCost","timeframe":"MonthToDate","dataset":{"granularity":"None","aggregation":{"cost":{"name":"Cost","function":"Sum"}},"grouping":[{"type":"Dimension","name":"MeterCategory"},{"type":"Dimension","name":"Meter"}]}}' \
    --query 'properties.rows' -o tsv | sort -t$'\t' -k1 -rn | awk -F'\t' '{printf "%10.4f  %-22s %s\n", $1, $2, $3; t += $1} END {printf "%10.4f  total this month\n", t}'
}

status() {
  echo "VM: $(power)"
  az containerapp show -g "$GROUP" -n hopwake --query '{revision:properties.latestRevisionName,image:properties.template.containers[0].image,minReplicas:properties.template.scale.minReplicas,url:properties.configuration.ingress.fqdn}' -o table
  stopped && return
  az vm run-command invoke -g "$GROUP" -n hopwake-data --command-id RunShellScript \
    --scripts 'docker compose ls; docker ps --format "{{.Names}}\t{{.Status}}" | sort; uptime; df -h / | tail -1' \
    --query 'value[0].message' -o tsv
}

down() {
  [ "$(az group exists -n "$GROUP")" = true ] || { echo "no group $GROUP"; return; }
  [ "$(az group show -n "$GROUP" --query tags.app -o tsv)" = "$TAG_APP" ] || { echo "$GROUP is not tagged app=$TAG_APP; not deleting it"; exit 1; }
  local vault; vault=$(out vault 2>/dev/null || true)
  az group delete -n "$GROUP" --yes
  [ -z "$vault" ] || az keyvault purge -n "$vault" -l "$LOCATION" 2>/dev/null || true
  echo "groups left with app=$TAG_APP: $(az group list --tag "app=$TAG_APP" --query '[].name' -o tsv)"
}

case ${1:-} in
  up|infra|deploy|start|stop|google|checks|cost|status|down) "$1" ;;
  *) sed -n '2,23p' "$0"; exit 2 ;;
esac
