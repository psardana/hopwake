#!/usr/bin/env bash
# Refreshes a scenario guide's captured values and screenshots from a real run
# (docs/guides/<scenario>.md, data/<scenario>.json, img/). It starts the
# scenario and Hopwake, waits for the planted faults and their alerts,
# captures, takes the screenshots, renders the guide and stops everything.
#
#   scripts/guide-capture.sh energy-storage
#   KEEP=1 scripts/guide-capture.sh energy-storage   leave it running after
#
# Needs Docker, Go and uv (for the screenshots; set CHROME to a Chromium
# binary if Playwright's own is not installed). Takes about 12 minutes.
set -euo pipefail
cd "$(dirname "$0")/.."

scenario=${1:?usage: scripts/guide-capture.sh <scenario>}
api=http://localhost:8090
token=hopwake-dev-checks

fleet_state() { # device → its state on the fleet page
  curl -s -H "Authorization: Bearer $token" "$api/api/fleet" |
    python3 -c "import json,sys; d={x['device']:x['state'] for x in json.load(sys.stdin)['devices']}; print(d.get('$1',''))"
}
wait_for() { # message, then a command that succeeds when ready; up to 15 minutes
  local what=$1; shift
  echo "waiting for $what…"
  for _ in $(seq 1 180); do "$@" && return 0; sleep 5; done
  echo "gave up waiting for $what" >&2; exit 1
}

case $scenario in
  energy-storage)
    compose=reference/energy-storage/compose.yaml
    BRIDGE_FAULT_DROP_DEVICES=EMS0000042 TSDB_FAULT_SKIP_SYSTEMS=100046 FAULT_AFTER=150s \
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/energy-storage/rules.yaml HOPWAKE_PROTOS=../reference/energy-storage/protos \
    HOPWAKE_PROFILES=../reference/energy-storage/profiles HOPWAKE_FLEET=../reference/energy-storage/fleet.txt \
    HOPWAKE_NETWORK=hopwake-energy-storage_default \
      docker compose -f deploy/compose.yaml up -d --build
    device=EMS0000030 stopped=EMS0000043
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/EMS0000032/watch"
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state EMS0000042)\" = stopped ] && [ \"\$(\"$0\" --state EMS0000046)\" = stopped ]"
    echo "letting the alerts arrive (they wait 2 minutes)…"; sleep 150
    docker run --rm --network hopwake-energy-storage_default curlimages/curl:8.11.1 -s webhook-sink:8099/received >/tmp/guide-alerts.json
    note="the energy-storage scenario on one machine"
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  --state) fleet_state "$2"; exit 0 ;;
  *) echo "no capture recipe for $scenario yet" >&2; exit 2 ;;
esac

go run ./cmd/guidedoc capture -scenario "$scenario" -device "$device" -alerts /tmp/guide-alerts.json -note "$note"
uv run --quiet scripts/guide-screens.py "$scenario" device="$device" stopped="$stopped"
go run ./cmd/guidedoc render -scenario "$scenario"
[ -n "${KEEP:-}" ] || stop
echo "done: review git diff docs/guides"
