#!/usr/bin/env bash
# First outside team demo: ready for a first outside team. Guides whose values come from
# real runs and stay true in CI; alerts that say less and say the right
# thing; mappings you can trust; the journey view when an ID comes back; the
# install paths; and the publish-day check. Steps 2 to 4 run against the
# Azure deployment (scripts/azure-live.sh): the demo starts it if it is
# stopped, stops it again at the end, and changes nothing there but one
# silence it sets and removes.
#
#   scripts/demo-first-team.sh             walk through it, pausing between steps
#   scripts/demo-first-team.sh --no-pause  run straight through (about 10 minutes)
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
power() { az vm get-instance-view -g "$GROUP" -n hopwake-data --query "instanceView.statuses[?starts_with(code, 'PowerState/')].code | [0]" -o tsv | sed 's|PowerState/||'; }

step "1. Six guides, each from a real run, checked in CI"
echo "Each guide follows one real reading through every hop. Its values, verdicts, alerts and"
echo "screenshots come from a run (scripts/guide-capture.sh), and CI fails when a guide no longer"
echo "matches what was captured:"
for f in docs/guides/data/*.json; do
  python3 -c "
import json, sys
d = json.load(open(sys.argv[1]))
j = d['journey']
print('  %-12s %2d hops  device %-12s captured %s  %d verdicts, %d mappings, %d alerts' % (
  d['scenario'], len(j['hops']), j['device'], d['captured_at'][:10],
  len(d.get('verdicts') or []), len(d.get('mappings') or []), len(d.get('alerts') or [])))" "$f"
done
echo
printf '  go run ./cmd/guidedoc check: '
go run ./cmd/guidedoc check >/dev/null 2>&1 && echo "every guide matches its capture" || echo "a guide is out of date"
wait_key

was=$(power)
if [ "$was" != running ]; then
  step "Starting the Azure deployment for steps 2 to 4 (it was $was)"
  scripts/azure-live.sh start | tail -1
fi
URL=$(out publicUrl) VAULT=$(out vault)
CHECKS=$(az keyvault secret show --vault-name "$VAULT" -n checks-token --query value -o tsv)
API=$URL/p/mqtt-kafka
get() { curl -s -H "Authorization: Bearer $CHECKS" "$API$1"; }

step "2. Alerts that say the right thing"
echo "Silence a device for 10 minutes, as for a firmware rollout. A stop it holds back is told"
echo "when the silence ends, if it still lasts:"
id=$(curl -s -X POST -H "Authorization: Bearer $CHECKS" -H 'Content-Type: application/json' \
  -d '{"devices":"SN00000044","minutes":10,"note":"first outside team demo"}' "$API/api/silences" | python3 -c "import json,sys; print(json.load(sys.stdin).get('id',''))")
get /api/silences | python3 -c "
import json, sys
for s in json.load(sys.stdin):
    print('  %s  %-12s %-12s until %s  by %s  (%s)' % (s['id'], s['devices'], s.get('channel') or 'all channels', s['until'][:19], s.get('by') or '?', s.get('note') or ''))"
curl -s -o /dev/null -X DELETE -H "Authorization: Bearer $CHECKS" "$API/api/silences/$id" && echo "  removed it again"
echo
echo "Whether Hopwake sees every hop (a tap that is not watching is told as blind, not as lost readings):"
get /api/fleet | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('  hops not fully watched:', ', '.join(b['hop'] for b in d['tap']) or 'none')
c = {}
for x in d['devices']: c[x['state']] = c.get(x['state'], 0) + 1
print('  devices:', ', '.join('%d %s' % (n, s) for s, n in sorted(c.items())))"
wait_key

step "3. One reading when a journey ID comes back"
echo "These devices count again from the start after each restart, so a journey ID names a reading"
echo "from each deploy. The journey view now shows one reading and lists when the others were:"
AZ=$URL/p/azure
curl -s -H "Authorization: Bearer $CHECKS" "$AZ/api/journeys/0691ea7ca63a802e5d955da45bb21894" | python3 -c "
import json, sys
d = json.load(sys.stdin)
h = d['hops']
print('  this reading: %d hops from %s' % (len(h), h[0]['at'][:19] if h else '-'))
print('  other readings with this ID: %d, the newest from %s' % (len(d.get('others') or []), (d.get('others') or [{}])[-1].get('first', '-')[:19]))"
wait_key

step "4. Both projects still pass their shared checks in the cloud"
HOPWAKE_CHECKS_TOKEN=$CHECKS API=$URL/p/azure scripts/check-scenario.sh reference/azure/cloud-checks.env 2>&1 | grep -E '^\| [0-9]' | sed 's/^/  /'
HOPWAKE_CHECKS_TOKEN=$CHECKS API=$API scripts/check-scenario.sh reference/mqtt-kafka/checks.env 2>&1 | grep -E '^\| [0-9]' | sed 's/^/  /'
if [ "$was" != running ]; then
  scripts/azure-live.sh stop | tail -1
fi
wait_key

step "5. Queries tested against a real ClickHouse"
echo "A throwaway ClickHouse in Docker, the collector's span table and the journey service's schema:"
HOPWAKE_DB_TESTS=require go test ./cmd/journey -run 'TestDB' -count=1 -v 2>&1 | grep -E '^(--- |ok|FAIL)' | sed 's/^/  /'
wait_key

step "6. Install it beside your own pipeline"
echo "The Compose bundle and the Helm chart, with the example rules a new team starts from:"
go test ./cmd/journey -run TestShippedExampleRulesLoadAsAProject -count=1 >/dev/null && echo "  the bundle's and the chart's example rules load as a project"
if command -v helm >/dev/null; then
  echo "  helm template renders: $(helm template hopwake deploy/helm/hopwake 2>/dev/null | grep -c '^kind:') objects ($(helm template hopwake deploy/helm/hopwake 2>/dev/null | sed -n 's/^kind: //p' | sort | uniq -c | awk '{printf "%s %s, ", $1, $2}' | sed 's/, $//'))"
fi
wait_key

step "7. Publish day"
echo "scripts/publish-day.sh check is read-only: every queued change landed, CI green, no blocked word,"
echo "key or earlier scenario name in the tree or history, community files, images, bundle and chart."
echo "It runs the whole CI and builds the images, so it takes a few minutes; here, its first lines:"
scripts/publish-day.sh check 2>&1 | sed -n '3,6p' | sed 's/^/  /'
echo "  … (docs/releasing.md has the full checklist and the history choice)"
bold "Done."
