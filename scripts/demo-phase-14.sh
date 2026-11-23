#!/usr/bin/env bash
# Phase 14 demo: Google Cloud end to end. A Pub/Sub, Dataflow and BigQuery
# pipeline runs here on emulators, its job on Beam's direct runner: a device
# the job leaves out, rows BigQuery refuses with its reason, and how the job
# changes the fields; then what the same pipeline showed on a real project,
# with the job on Dataflow and Hopwake on GKE Autopilot with no key; and the
# chart's settings for GKE. Needs Docker with about 3 GB free memory.
#
#   scripts/demo-phase-14.sh             walk through it, pausing between steps
#   scripts/demo-phase-14.sh --no-pause  run straight through (about 10 minutes)
set -uo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."

PAUSE=1
for arg in "$@"; do
  case "$arg" in
    --no-pause) PAUSE=0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

API=http://localhost:8090
TOKEN=hopwake-dev-checks
REVIEWS=${HOPWAKE_REVIEWS:-../hopwake-reviews}
bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
step() { bold "── $*"; }
wait_key() { if [ "$PAUSE" = 1 ]; then read -r -p "Press Enter to continue… " _; fi; }
get() { curl -s -H "Authorization: Bearer $TOKEN" "$API$1"; }
until_state() { # until_state <device> <state> [seconds]
  local i
  for i in $(seq 1 $(( ${3:-420} / 5 ))); do
    [ "$(get "/api/devices/$1" | python3 -c "import json,sys; print(json.load(sys.stdin)['verdict']['state'])" 2>/dev/null)" = "$2" ] && return 0
    sleep 5
  done
  echo "  ($1 was not $2 in time)"
}
verdict() { get "/api/devices/$1" | python3 -c "import json,sys; v=json.load(sys.stdin)['verdict']; print('  %-8s %s' % (v['state'], v['sentence']))"; }

if [ -n "$(docker compose -f deploy/compose.yaml ps -q 2>/dev/null)" ]; then
  echo "Hopwake is running here already; stop it first (scripts/try.sh stop)." >&2
  exit 1
fi
docker compose -f deploy/compose.yaml build >/dev/null 2>&1

step "1. Pub/Sub, a Dataflow job and BigQuery, on emulators"
echo "  The job (Apache Beam, Java) reads the topic, marks what it parsed with the"
echo "  Java hook, and writes to BigQuery; the tap asks BigQuery, read-only, which"
echo "  rows arrived. Faults a minute in: dev-03 moves to a site the job does not"
echo "  know; dev-07 sends its humidity as text."
HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=60s \
  docker compose -f reference/dataflow/compose.yaml up -d --build >/dev/null 2>&1
HOPWAKE_RULES=../reference/dataflow/rules.yaml HOPWAKE_FLEET=../reference/dataflow/fleet.txt \
HOPWAKE_NETWORK=hopwake-dataflow_default TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085 \
HOPWAKE_STORE_BIGQUERY='project=hopwake-local;endpoint=http://bigquery:9050' \
  docker compose -f deploy/compose.yaml up -d --build >/dev/null 2>&1
for _ in $(seq 1 60); do curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" "$API/api/fleet" && break; sleep 5; done
curl -s -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"minutes":60,"note":"phase 14 demo"}' "$API/api/devices/dev-02/watch"
until_state dev-03 stopped
until_state dev-07 stopped
verdict dev-01; verdict dev-03; verdict dev-07
wait_key

step "2. How the job changes the fields, from the hook's samples and BigQuery's rows"
sleep 20
get /api/mappings | python3 -c "
import json, sys
for e in json.load(sys.stdin)['edges']:
    rel = ', '.join('%s = %s' % (r['out'], r['expr']) for r in e.get('relations', []) if r['kind'] == 'equal')
    print('  %-22s -> %-22s %4d pairs: %s' % (e['from'], e['to'], e['pairs'], rel))"
docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1
docker compose -f reference/dataflow/compose.yaml down -v >/dev/null 2>&1
wait_key

step "3. On a real project: the job on Dataflow, Hopwake on GKE Autopilot"
f=$REVIEWS/reviews/phase-14/gcp-dataflow-real-2026-11-23.txt
if [ -f "$f" ]; then
  grep -E '^\| [0-9]' "$f" | sed 's/^/  /'
  sed -n '/^Fleet verdicts/,/^$/p' "$f" | sed 's/^/  /'
  grep -E '^What asking BigQuery cost' "$f" | sed 's/^/  /'
else
  echo "  (the run's results are in the reviews repository: $f)"
fi
wait_key

step "4. The Helm chart on GKE: the tap's identity and internal load balancers"
helm template hopwake deploy/helm/hopwake --set existingSecret=s --set tap.serviceAccount.create=true \
  --set collector.service.type=LoadBalancer --set-string 'collector.service.annotations.networking\.gke\.io/load-balancer-type=Internal' 2>/dev/null \
  | grep -E 'kind: ServiceAccount|serviceAccountName|load-balancer-type|type: LoadBalancer' | sed 's/^/  /'
echo "  The roles go to the tap's Kubernetes service account itself (Workload Identity"
echo "  Federation for GKE): no key anywhere (scripts/cloud-gcp-dataflow.sh)."
wait_key

step "5. Checks"
printf '  go run ./cmd/guidedoc check: '
go run ./cmd/guidedoc check >/dev/null 2>&1 && echo "every guide matches its capture" || echo "a guide is out of date"
bold "Done."
exit
}
