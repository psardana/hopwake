#!/usr/bin/env bash
# Phase 7 demo: Hopwake on Azure, always on, with sign-in and two projects.
# It runs against the live deployment (scripts/azure-live.sh) and changes
# nothing there; it reads the tokens it needs from the deployment's vault.
#
#   scripts/demo-phase-7.sh             walk through it, pausing between steps
#   scripts/demo-phase-7.sh --no-pause  run straight through (about 8 minutes)
#   scripts/demo-phase-7.sh --local     also start the energy-storage project
#                                       locally with the test sign-in (Dex),
#                                       to browse it as owner@hopwake.test
#   scripts/demo-phase-7.sh --stop      stop what --local started
set -uo pipefail
cd "$(dirname "$0")/.."

PAUSE=1 LOCAL=0
for arg in "$@"; do
  case "$arg" in
    --no-pause) PAUSE=0 ;;
    --local) LOCAL=1 ;;
    --stop)
      docker compose -f deploy/compose.yaml down -v --remove-orphans
      docker compose -f reference/energy-storage/compose.yaml down -v --remove-orphans
      exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

GROUP=${AZURE_LIVE_GROUP:-hopwake-live}
bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
step() { bold "── $*"; }
wait_key() { if [ "$PAUSE" = 1 ]; then read -r -p "Press Enter to continue… " _; fi; }
out() { az deployment group show -g "$GROUP" -n live --query "properties.outputs.$1.value" -o tsv; }
URL=$(out publicUrl) VAULT=$(out vault)
secret() { az keyvault secret show --vault-name "$VAULT" -n "$1" --query value -o tsv; }
code() { curl -s -o /dev/null -w '%{http_code}' --max-time 8 "$@"; }

step "1. Hopwake is up on Azure, and nothing is open"
echo "The journey service runs as a Container App at Azure's default address, with HTTPS."
echo "Without a session or a token, the page and every API answer 401; plain HTTP is sent to HTTPS."
printf '  %-46s %s\n' "page  $URL" "$(code "$URL/")"
printf '  %-46s %s\n' "API   /p/azure/api/fleet" "$(code "$URL/p/azure/api/fleet")"
printf '  %-46s %s\n' "http:// redirect" "$(code "${URL/https:/http:}/")"
ip=$(az network public-ip show -g "$GROUP" -n hopwake-data --query ipAddress -o tsv)
echo "The data VM has a public address for its outbound traffic only. From the internet:"
for port in 9000 4318 8123 22; do
  printf '  %-46s %s\n' "VM port $port" "$(nc -z -G 5 "$ip" "$port" >/dev/null 2>&1 && echo OPEN || echo 'no answer')"
done
wait_key

step "2. Every token is scoped to its project and its role"
tap=$(secret tap-token-azure) checks=$(secret checks-token)
echo "The Azure tap's token reads its own project's aliases, and is refused in the other project."
echo "The tap's token may not read the fleet (it has no viewer role); the checks token reads both projects."
printf '  %-58s %s\n' "tap-azure  → /p/azure/api/aliases" "$(code -H "Authorization: Bearer $tap" "$URL/p/azure/api/aliases")"
printf '  %-58s %s\n' "tap-azure  → /p/energy-storage/api/aliases" "$(code -H "Authorization: Bearer $tap" "$URL/p/energy-storage/api/aliases")"
printf '  %-58s %s\n' "checks     → /p/energy-storage/api/fleet" "$(code -H "Authorization: Bearer $checks" "$URL/p/energy-storage/api/fleet")"
printf '  %-58s %s\n' "tap-azure  → /p/azure/api/fleet" "$(code -H "Authorization: Bearer $tap" "$URL/p/azure/api/fleet")"
printf '  %-58s %s\n' "a made-up token → /p/azure/api/fleet" "$(code -H "Authorization: Bearer not-a-token" "$URL/p/azure/api/fleet")"
echo "Projects the checks token may see: $(curl -s -H "Authorization: Bearer $checks" "$URL/api/projects")"
wait_key

step "3. Two projects in one Hopwake, each with its standing faults"
for p in azure energy-storage; do
  curl -s -H "Authorization: Bearer $checks" "$URL/p/$p/api/fleet" | python3 -c "
import json, sys, collections
d = json.load(sys.stdin)['devices']
c = collections.Counter(x['state'] for x in d)
print('  %-15s %3d devices  %s' % ('$p', len(d), ', '.join('%d %s' % (n, s) for s, n in c.most_common())))
for x in d:
    if x['state'] == 'stopped': print('      %-14s stopped at %s' % (x['device'], x.get('stopped_at') or '?'))"
done
wait_key

step "4. Both projects pass their shared checks in the cloud"
CHECK_WAIT=${CHECK_WAIT:-120} scripts/azure-live.sh checks 2>/dev/null | sed -n '/^| Check/,/^| 7/p'
wait_key

step "5. What runs, and what it costs"
scripts/azure-live.sh status 2>/dev/null | grep -E 'hopwake|load average|/dev/root|Revision|^-' | grep -v '^\[' | head -30
echo
echo "Cost so far this month (Azure prices usage a day or so late):"
scripts/azure-live.sh cost 2>/dev/null | tail -12
echo "Estimate at list prices: \$128.12 a month (ADR 0033); the budget alert is at \$150."
wait_key

if [ "$LOCAL" = 1 ]; then
  step "6. The same, locally: sign in with the test provider"
  echo "Starting the energy-storage project and Hopwake with Dex on this machine…"
  HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
    docker compose -f reference/energy-storage/compose.yaml up -d --build --quiet-pull >/dev/null 2>&1
  HOPWAKE_RULES=../reference/energy-storage/rules.yaml HOPWAKE_PROTOS=../reference/energy-storage/protos \
    HOPWAKE_PROFILES=../reference/energy-storage/profiles HOPWAKE_FLEET=../reference/energy-storage/fleet.txt \
    HOPWAKE_NETWORK=hopwake-energy-storage_default \
    docker compose -f deploy/compose.yaml up -d --build --quiet-pull >/dev/null 2>&1
  echo "Open http://localhost:8090 and sign in as owner@hopwake.test (password hopwake-owner), or as"
  echo "viewer@hopwake.test (hopwake-viewer), who sees the fleet but may not watch a device."
  echo "Stop it with: scripts/demo-phase-7.sh --stop"
fi

bold "Done. Browse it at $URL"
