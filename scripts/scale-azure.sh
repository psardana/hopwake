#!/usr/bin/env bash
# Runs the fleet-scale test (scripts/scale-test.sh) on a temporary Azure VM,
# for fleets larger than a laptop holds:
#
#   scripts/scale-azure.sh up      a resource group with one VM (Docker installed), tagged app=hopwake
#   scripts/scale-azure.sh run     copies the working tree there and runs the test; DEVICES, INTERVAL, MEASURE as there
#   scripts/scale-azure.sh down    deletes the resource group, and with it everything up made
#
# The VM is SCALE_SIZE (default Standard_D8ps_v6: 8 Arm cores, 32 GB, about
# $0.34 an hour in Germany West Central) in AZURE_LOCATION. A run of 10
# million sensors takes about an hour; up to down, budget two.
# The SSH key and the VM's address live in HOPWAKE_CLOUD_DIR (default $TMPDIR/hopwake-scale).
set -euo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."
LOC=${AZURE_LOCATION:-germanywestcentral}
SIZE=${SCALE_SIZE:-Standard_D8ps_v6}
RG=hopwake-scale
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-scale}
ssh_() { ssh -i "$STATE/key" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$STATE/known_hosts" "hopwake@$(cat "$STATE/ip")" "$@"; }

up() {
  mkdir -p "$STATE"; chmod 700 "$STATE"
  [ -f "$STATE/key" ] || ssh-keygen -q -t ed25519 -N "" -f "$STATE/key" -C hopwake-scale
  az group create -n "$RG" -l "$LOC" --tags app=hopwake -o none
  cat >"$STATE/cloud-init.yaml" <<'CI'
#cloud-config
package_update: true
packages: [docker.io, docker-compose-v2, python3, rsync]
runcmd:
  - usermod -aG docker hopwake
CI
  az vm create -g "$RG" -n hopwake-scale --size "$SIZE" --image Canonical:ubuntu-24_04-lts:server-arm64:latest \
    --admin-username hopwake --ssh-key-values "$STATE/key.pub" --os-disk-size-gb 128 --public-ip-sku Standard \
    --custom-data "$STATE/cloud-init.yaml" --tags app=hopwake --nsg-rule SSH -o none
  az vm show -d -g "$RG" -n hopwake-scale --query publicIps -o tsv >"$STATE/ip"
  echo "waiting for Docker on $(cat "$STATE/ip")"
  until ssh_ "docker info >/dev/null 2>&1"; do sleep 10; done
  echo "ready: scripts/scale-azure.sh run"
}

run() {
  # The working tree, without build output or Git history.
  tar --exclude=.git --exclude=bin --exclude='*/target' --exclude='*/node_modules' --exclude='*/obj' -czf "$STATE/tree.tgz" .
  ssh_ "rm -rf hopwake && mkdir hopwake"
  scp -q -i "$STATE/key" -o UserKnownHostsFile="$STATE/known_hosts" "$STATE/tree.tgz" "hopwake@$(cat "$STATE/ip"):tree.tgz"
  ssh_ "tar -xzf tree.tgz -C hopwake && cd hopwake && DEVICES=${DEVICES:-10000000} INTERVAL=${INTERVAL:-5m} MEASURE=${MEASURE:-10m} scripts/scale-test.sh" | tee "$STATE/result.txt"
  ssh_ "nproc; free -g | sed -n 2p" | tee -a "$STATE/result.txt"
}

down() {
  az group delete -n "$RG" --yes
  echo "left with the tag app=hopwake in $RG:"
  az resource list -g "$RG" -o tsv 2>/dev/null || echo "  nothing: the group is gone"
}

case ${1:-} in
  up) up ;;
  run) run ;;
  down) down ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
exit
}
