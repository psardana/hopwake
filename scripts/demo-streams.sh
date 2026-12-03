#!/usr/bin/env bash
# Streams and ingest demo: more streams and ingest, each followed without changing the
# pipeline. RabbitMQ through a queue of the tap's own; NATS core subjects and a
# JetStream stream through a consumer whose rights name only it; Google Cloud
# Pub/Sub on Google's emulator, with a filter that leaves a device out; and
# devices that post over HTTP and CoAP to an ingest service whose hook says
# what it refused, and why. Each runs locally with its faults brought
# forward, then stops. Needs Docker with about 4 GB free memory.
#
#   scripts/demo-streams.sh             walk through it, pausing between steps
#   scripts/demo-streams.sh --no-pause  run straight through (about 20 minutes)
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
bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
step() { bold "── $*"; }
wait_key() { if [ "$PAUSE" = 1 ]; then read -r -p "Press Enter to continue… " _; fi; }
get() { curl -s -H "Authorization: Bearer $TOKEN" "$API$1"; }
# The planted faults start a fixed time after the scenario does; a state
# read before then can be a pipeline still starting.
past() { # past <seconds since the scenario started>
  local left=$(( $1 - (SECONDS - started) ))
  [ "$left" -le 0 ] || { echo "  (letting the planted faults begin: ${left}s)"; sleep "$left"; }
}
until_verdict() { # until_verdict <device> <route or ""> <python condition on v> [seconds]
  local i
  for i in $(seq 1 $(( ${4:-300} / 5 ))); do
    get "/api/devices/$1${2:+?route=$2}" | python3 -c "import json,sys; v=json.load(sys.stdin)['verdict']; sys.exit(0 if ($3) else 1)" 2>/dev/null && return 0
    sleep 5
  done
  echo "  ($1 did not get there in time)"
}
verdict() { # verdict <device> [route]
  get "/api/devices/$1${2:+?route=$2}" | python3 -c "import json,sys; v=json.load(sys.stdin)['verdict']; print('  %-8s %s' % (v['state'], v['sentence']))"
}
fleet() {
  get /api/fleet | python3 -c "
import json, sys
for x in json.load(sys.stdin)['devices']:
    chans = x.get('channels') or []
    extra = '  ' + ', '.join('%s %s' % (c['route'], c['state']) for c in chans) if len(chans) > 1 else ''
    print('  %-18s %-8s %s%s' % (x['device'], x['state'], x.get('stopped_at') or '', extra))"
}
hopwake_up() { # hopwake_up <scenario> [VAR=value ...]
  local s=$1; shift
  env HOPWAKE_RULES=../reference/$s/rules.yaml HOPWAKE_FLEET=../reference/$s/fleet.txt HOPWAKE_NETWORK=hopwake-${s}_default "$@" \
    docker compose -f deploy/compose.yaml up -d --build >/dev/null 2>&1
  local i
  for i in $(seq 1 60); do curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" "$API/api/fleet" && return 0; sleep 5; done
}
down() { # down <scenario>
  docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1
  docker compose -f "reference/$1/compose.yaml" down -v >/dev/null 2>&1
}
scenario_up() { # scenario_up <scenario> [VAR=value ...]
  local s=$1; shift
  env HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 "$@" \
    docker compose -f "reference/$s/compose.yaml" up -d --build >/dev/null 2>&1
  started=$SECONDS
}

step "1. Thirteen guides, each from a real run, checked in CI"
for f in docs/guides/data/*.json; do
  python3 -c "
import json, sys
d = json.load(open(sys.argv[1]))
print('  %-11s %2d hops  device %-17s captured %s' % (d['scenario'], len(d['journey']['hops']), d['journey']['device'], d['captured_at'][:10]))" "$f"
done
printf '  go run ./cmd/guidedoc check: '
go run ./cmd/guidedoc check >/dev/null 2>&1 && echo "every guide matches its capture" || echo "a guide is out of date"
echo "  scripts/try.sh lists every pipeline, and starts any one of them with its faults planted:"
scripts/try.sh | sed -n '3,15p'
wait_key

step "2. RabbitMQ: exchanges read through a queue of the tap's own"
scenario_up rabbitmq FAULT_AFTER=60s
hopwake_up rabbitmq TAP_RABBITMQ=amqp://hopwake-tap:hopwake-tap@rabbitmq:5672/
docker logs hopwake-tap-1 2>&1 | grep -m1 "rabbitmq: watching" | sed 's/^[0-9/ :]*/  tap: /'
past 100
until_verdict dev-03 "" "v['state']=='stopped'"
until_verdict dev-04 "" "v['state']=='stopped' and v.get('rejected',0)>0"
verdict dev-01; verdict dev-03; verdict dev-04
down rabbitmq
wait_key

step "3. NATS: core subjects, a queue group, a JetStream stream"
scenario_up nats FAULT_AFTER=60s
hopwake_up nats TAP_NATS=nats://hopwake-tap:hopwake-tap@nats:4222
docker logs hopwake-tap-1 2>&1 | grep -m1 "nats: watching" | sed 's/^[0-9/ :]*/  tap: /'
echo "  The tap's user may not pull from or change the store's consumer:"
docker run --rm --network hopwake-nats_default natsio/nats-box:0.18.1 \
  nats -s nats://hopwake-tap:hopwake-tap@nats:4222 req '$JS.API.CONSUMER.MSG.NEXT.READINGS.store' '{"batch":1}' --timeout 2s 2>&1 \
  | grep -m1 -o 'Permissions Violation for Publish to "[^"]*"' | sed 's/^/  nats: /'
past 100
until_verdict dev-05 "" "v['state']=='stopped' and v.get('rejected',0)>0"
until_verdict dev-07 "" "v['state']=='stopped' and v.get('rejected',0)>0"
verdict dev-01; verdict dev-05; verdict dev-07
down nats
wait_key

step "4. Google Cloud Pub/Sub, on Google's emulator: a filter that leaves a device out"
scenario_up pubsub FAULT_AFTER=60s
hopwake_up pubsub TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085
docker logs hopwake-tap-1 2>&1 | grep -m1 "pubsub: watching" | sed 's/^[0-9/ :]*/  tap: /'
past 100
until_verdict dev-06 "" "v['state']=='stopped'"
until_verdict dev-08 "" "v['state']=='stopped' and v.get('rejected',0)>0"
verdict dev-01; verdict dev-06; verdict dev-08
down pubsub
wait_key

step "5. HTTP and CoAP: an ingest service says what it refused, and why"
scenario_up http-coap FAULT_AFTER=60s
hopwake_up http-coap
past 100
until_verdict dev-03 "" "v['state']=='stopped' and v.get('rejected',0)>0"
until_verdict dev-08 "" "v['state']=='stopped' and v.get('rejected',0)>0"
verdict dev-01; verdict dev-03; verdict dev-08
down http-coap
wait_key

step "6. Hooks in six languages mark receive, route and drop with a reason"
printf '  scripts/check-hooks.sh: '
scripts/check-hooks.sh >/dev/null 2>&1 && echo "every hook follows the contract" || echo "a hook does not follow the contract"
bold "Done."
exit
}
