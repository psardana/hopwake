#!/usr/bin/env bash
# Phases 12 and 13 demo: plants, stores and controllers, and fleets counted
# in millions. Twelve plants of 40 sensors, one plant's link cut, judged and
# alerted as one plant, with plants given by the fleet file; controllers read
# over OPC UA, signed and encrypted; a large fleet counted rather than
# listed, with what its storage would cost; and what was measured with
# millions of sensors and against a real Azure Data Explorer. Each scenario
# runs locally with its faults planted, then stops. Needs Docker with about
# 4 GB free memory.
#
#   scripts/demo-phase-13.sh             walk through it, pausing between steps
#   scripts/demo-phase-13.sh --no-pause  run straight through (about 15 minutes)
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
# enc DEVICE: a device ID as one URL path segment (OPC UA devices hold a /).
enc() { python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }
past() { # past <seconds since the scenario started>
  local left=$(( $1 - (SECONDS - started) ))
  [ "$left" -le 0 ] || { echo "  (letting the planted faults begin: ${left}s)"; sleep "$left"; }
}
until_state() { # until_state <device> <state> [seconds]
  local i
  for i in $(seq 1 $(( ${3:-300} / 5 ))); do
    [ "$(get "/api/devices/$(enc "$1")" | python3 -c "import json,sys; print(json.load(sys.stdin)['verdict']['state'])" 2>/dev/null)" = "$2" ] && return 0
    sleep 5
  done
  echo "  ($1 was not $2 in time)"
}
verdict() { # verdict <device>
  get "/api/devices/$(enc "$1")" | python3 -c "import json,sys; v=json.load(sys.stdin)['verdict']; print('  %-8s %s' % (v['state'], v['sentence']))"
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
received() { docker run --rm --network hopwake-plants_default curlimages/curl:8.11.1 -s webhook-sink:8099/received; }

if [ -n "$(docker compose -f deploy/compose.yaml ps -q 2>/dev/null)" ]; then
  echo "Hopwake is running here already; stop it first (scripts/try.sh stop)." >&2
  exit 1
fi

# Hopwake's images first: the faults begin a minute after each pipeline
# starts, and a first build takes longer than that.
docker compose -f deploy/compose.yaml build >/dev/null 2>&1

step "1. Plants: P-07's link is cut; one verdict and one alert for the plant"
echo "  Twelve plants of 40 sensors; the fleet file gives each sensor its plant,"
echo "  and two sensors of P-12 that never reported. The list stops at 100 devices,"
echo "  so the fleet of 482 is counted, not listed."
scenario_up plants FAULT_AFTER=60s
hopwake_up plants HOPWAKE_FLEET=../reference/plants/fleet-groups.txt HOPWAKE_FLEET_LIST_MAX=100
past 130
until_state dev-0241 silent
until_state dev-0081 silent
for i in $(seq 1 30); do received | grep -q 'plant:P-07' && break; sleep 10; done
get /api/fleet | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('  fleet: %d devices judged, %d listed (with trouble), %d healthy counted' % (d.get('devices_total', len(d['devices'])), len(d['devices']), d.get('healthy_not_listed', 0)))
for g in d['groups'][:3]:
    print('  %-6s %3d devices  %3d ok  %2d silent  %d not seen yet  %s' % (g['value'], g['devices'], g['ok'], g['silent'], g['other'], (g.get('event') or {}).get('sentence', '')))"
echo "  The webhook received:"
received | python3 -c "
import json, sys
for a in json.load(sys.stdin):
    who = 'plant %s, a plant of %d devices' % (a['group'].split(':')[1], a['group_size']) if a.get('group') else '%d devices: %s' % (len(a['devices']), ', '.join(a['devices'][:3]))
    print('    %s %s: %s' % (a['event'], a['state'], who))" 2>/dev/null
wait_key

step "2. Storage: what recording every reading costs, and what sampling would"
get /api/storage | python3 -c "
import json, sys
d = json.load(sys.stdin)
mib = lambda b: '%.0f MiB' % (b / 2**20)
print('  now: %s a day; %s once every table holds its retention' % (mib(d['per_day']), mib(d['steady'])))
for o in d['options']:
    if o['n'] > 1: print('  one reading in %d (TAP_SAMPLE=%d): %s' % (o['n'], o['n'], mib(o['steady'])))
print('  (the fleet page shows this once a store would need over 100 GiB; Hopwake never samples by itself)')"
down plants
wait_key

step "3. Controllers over OPC UA, signed and encrypted"
scenario_up opcua FAULT_AFTER=60s
hopwake_up opcua HOPWAKE_OPCUA_PASSWORD=hopwake-tap
docker logs hopwake-tap-1 2>&1 | grep -m2 -E "opcua (plc-1|plc-2): watching" | sed 's/^[0-9/ :]*/  tap: /'
docker logs hopwake-tap-1 2>&1 | grep -m1 "made a certificate" | sed 's/^[0-9/ :]*/  tap: /' | cut -c1-120
past 110
until_state plc-2/SlowUInt3 stopped
verdict plc-1/SlowUInt1; verdict plc-2/SlowUInt3; verdict plc-1/SlowUInt5
down opcua
wait_key

step "4. Stores that take readings by themselves, and millions of sensors: as measured"
echo "  Postgres and Azure Data Explorer, asked read-only which readings arrived"
echo "  (docs/guides/stores.md, captured on Microsoft's emulator):"
python3 -c "
import json
d = json.load(open('docs/guides/data/stores.json'))
for v in d['verdicts']:
    if v['state'] != 'ok': print('   ', v['sentence'])"
echo "  Fleet scale (docs/sizing.md):"
sed -n '/^## Measured/,/^## Storage/p' docs/sizing.md | grep '^|' | sed 's/^/    /'
wait_key

step "5. Checks"
printf '  go run ./cmd/guidedoc check: '
go run ./cmd/guidedoc check >/dev/null 2>&1 && echo "every guide matches its capture" || echo "a guide is out of date"
bold "Done."
exit
}
