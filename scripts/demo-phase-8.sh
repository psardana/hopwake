#!/usr/bin/env bash
# Phase 8 demo: alerts when a device stops, payload samples from hooks, and
# access by group. Steps 1, 2 and 4 run against the live Azure deployment
# (scripts/azure-live.sh) and change nothing there but the watch list (the
# devices of step 2, watched for two hours); step 3 runs the group tests
# against their stand-ins on this machine.
#
#   scripts/demo-phase-8.sh             walk through it, pausing between steps
#   scripts/demo-phase-8.sh --no-pause  run straight through (about 5 minutes)
set -uo pipefail
cd "$(dirname "$0")/.."

PAUSE=1
for arg in "$@"; do
  case "$arg" in
    --no-pause) PAUSE=0 ;;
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
vm() { az vm run-command invoke -g "$GROUP" -n hopwake-data --command-id RunShellScript --scripts "$1" --query 'value[0].message' -o tsv | sed -n '/\[stdout\]/,/\[stderr\]/p' | sed '1d;$d'; }
CHECKS=$(secret checks-token)
API=$URL/p/energy-storage

step "1. Alerts: Hopwake tells a team when a device stops"
echo "The energy-storage project sends its alerts to a webhook (a stand-in receiver on the data VM,"
echo "reachable only from the Container Apps subnet). One message per channel, place and reason,"
echo "once a stop has lasted 2 minutes, never in the first 3 after the journey service starts."
echo
echo "What the receiver got since it last started:"
vm 'curl -s 10.40.1.4:8099/received | python3 -c "
import json, sys
for x in json.load(sys.stdin):
    print(\"  %-8s %-7s %-28s %-26s %s\" % (x[\"event\"], x[\"state\"], \",\".join(x[\"devices\"]), x.get(\"stops_at\", \"\"), x.get(\"reason\", \"\")[:50]))"'
echo
echo "What the journey service told, newest first (kept 30 days, so a restart neither repeats nor forgets):"
vm 'docker exec hopwake-clickhouse-1 clickhouse-client -q "SELECT event, title, toTimeZone(at, '"'"'UTC'"'"') FROM hopwake.alerts WHERE tenant = '"'"'energy-storage'"'"' ORDER BY at DESC LIMIT 1 BY title, event LIMIT 12 FORMAT TSV" | sed "s/^/  /"'
wait_key

step "2. Payload samples: the services' own hops can now be mapped"
echo "Hooks follow the capture list (the redact list and the watched devices) and send what the service"
echo "stored or served, redacted, for watched devices only. Watching six devices for two hours:"
for d in EMS0000020 EMS0000021 EMS0000030 EMS0000031 EMS0000032 EMS0000046; do
  curl -s -o /dev/null -X POST -H "Authorization: Bearer $CHECKS" -H 'Content-Type: application/json' \
    -d '{"minutes":120,"note":"Phase 8 demo"}' "$API/api/devices/$d/watch"
done
curl -s -H "Authorization: Bearer $CHECKS" "$API/api/capture" | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('  redact:', d['redact'] or 'nothing', ' watched:', ', '.join(w['device'] for w in d['watches']))"
echo
echo "Paired readings per edge of the measurements channel (the last 15 minutes):"
curl -s -H "Authorization: Bearer $CHECKS" "$API/api/mappings" | python3 -c "
import json, sys
d = json.load(sys.stdin)
for e in d['edges']:
    if e['route'] != 'measurements': continue
    rel = e.get('relations') or []
    ex = next((r for r in rel if r.get('kind') == 'scale'), rel[0] if rel else None)
    print('  %-36s → %-36s %4d pairs, %d devices%s' % (e['from'], e['to'], e.get('pairs') or 0, e.get('devices') or 0,
          ('   e.g. %s = %s' % (ex['out'], ex['expr'])) if ex else ''))"
echo "Before Phase 8 every edge into a hook: hop had 0 pairs. The device-marks edge stays at 0: device marks carry no payload."
wait_key

step "3. Access by group: Entra ID and Google Workspace, against stand-ins"
echo "Groups are read once at sign-in; only the groups some project names are kept; a directory that"
echo "fails costs the person their groups, never the sign-in. Not tried against a real directory."
go test ./internal/signin ./internal/access -count=1 -v -run 'Entra|Google|Directory|GroupSettings|GroupsMatch' 2>&1 \
  | grep -E '^(--- |ok|FAIL)' | sed 's/^/  /'
wait_key

step "4. Both projects still pass their shared checks in the cloud"
HOPWAKE_CHECKS_TOKEN=$CHECKS API=$URL/p/azure scripts/check-scenario.sh reference/azure/cloud-checks.env 2>&1 | grep -E '^\| [0-9]' | sed 's/^/  /'
HOPWAKE_CHECKS_TOKEN=$CHECKS API=$URL/p/energy-storage scripts/check-scenario.sh reference/energy-storage/checks.env 2>&1 | grep -E '^\| [0-9]' | sed 's/^/  /'
bold "Done."
