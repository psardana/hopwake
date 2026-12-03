#!/usr/bin/env bash
# Pipelines demo: three more kinds of pipeline, each followed without changing
# it. LoRaWAN through gateways and a network server; edge gateways that keep
# readings while they cannot send; sinks with no place for a hook, followed by
# their consumer groups. Each runs locally with its faults brought forward,
# then stops. Needs Docker with about 6 GB free memory.
#
#   scripts/demo-pipelines.sh             walk through it, pausing between steps
#   scripts/demo-pipelines.sh --no-pause  run straight through (about 15 minutes)
set -uo pipefail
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
hopwake_up() { # hopwake_up <scenario>
  HOPWAKE_RULES=../reference/$1/rules.yaml HOPWAKE_FLEET=../reference/$1/fleet.txt HOPWAKE_NETWORK=hopwake-$1_default \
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

step "1. Nine guides, each from a real run, checked in CI"
for f in docs/guides/data/*.json; do
  python3 -c "
import json, sys
d = json.load(open(sys.argv[1]))
print('  %-11s %2d hops  device %-17s captured %s' % (d['scenario'], len(d['journey']['hops']), d['journey']['device'], d['captured_at'][:10]))" "$f"
done
printf '  go run ./cmd/guidedoc check: '
go run ./cmd/guidedoc check >/dev/null 2>&1 && echo "every guide matches its capture" || echo "a guide is out of date"
wait_key

step "2. LoRaWAN: gateways, ChirpStack, an application"
echo "Ten sensors, three gateways, ChirpStack 4. The tap reads each gateway's frame header, not its"
echo "encrypted payload, and learns which network address is which sensor from ChirpStack's own events."
down lorawan
scenario_up lorawan FAULT_AFTER=45s
hopwake_up lorawan
past 100
until_verdict 70b3d57ed0000007 "" "v['state'] == 'stopped'" 240
echo "A healthy sensor, and one whose frames ChirpStack refuses (a wrong session key):"
verdict 70b3d57ed0000001
verdict 70b3d57ed0000007
get /api/devices/70b3d57ed0000001 | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('  alias learned:', ', '.join('%s %s at %s' % (a['kind'], a['value'], ', '.join(a['hops'])) for a in d['aliases']))"
down lorawan
wait_key

step "3. Edge gateways that store and forward"
echo "Three gateways mark what they do with each reading. gw-2 loses its uplink for a minute;"
echo "the broker refuses gw-3's readings, so it keeps them. Here each keeps at most 30 readings."
down edge
scenario_up edge FAULT_AFTER=30s OUTAGE=1m BUFFER=30
hopwake_up edge
past 75
until_verdict sensor-09 "" "v['state'] == 'held'" 180
echo "While gw-3 keeps them, its sensors' readings are held, not lost:"
verdict sensor-09
past 120
until_verdict sensor-05 "" "v['state'] == 'ok' and v.get('late', 0) > 0" 240
echo "gw-2 is back and sent what it kept: late readings, told apart from those it had to drop:"
verdict sensor-05
fleet | head -6
down edge
wait_key

step "4. Kafka Connect and Flink sinks, followed by their consumer groups"
echo "A JDBC sink to Postgres, an S3 sink and a Flink job read one topic. A reading reaches a sink when"
echo "the sink's committed offset passes it. dev-07 leaves out a field its schema requires."
down sinks
scenario_up sinks FAULT_AFTER=60s
hopwake_up sinks
past 130
until_verdict dev-07 database "v['state'] == 'stopped'" 360
echo "One channel per sink: Connect's sinks refuse dev-07's readings, with Connect's reason; Flink takes them:"
for r in database archive averages; do printf '  %-9s' "$r"; verdict dev-07 "$r" | sed 's/^  //'; done
verdict dev-01 database
down sinks
bold "Done."
