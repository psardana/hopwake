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
# One block, read whole before it runs, so editing this file mid-run cannot
# change what a running capture does.
{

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
    alerts=/tmp/guide-alerts.json also="" precision=1s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  plant)
    compose=reference/compose.yaml
    # 48 devices run; the fleet list expects 50. Four faults: the bridge drops
    # dev-00042 150 s in; dev-00043's firmware renames temp_c 150 s in; the
    # normaliser converts dev-00044 with the wrong constant; dev-00045 sends
    # its pressure as text.
    DEVICES=48 INTERVAL=1s BRIDGE_FAULT_DEVICES=dev-00042 BRIDGE_FAULT_DROP=1 BRIDGE_FAULT_AFTER=150s \
    FIRMWARE_RENAME_DEVICES=dev-00043 FIRMWARE_RENAME_AFTER=150s NORMALISER_FAULT_KELVIN_DEVICES=dev-00044 \
    FIRMWARE_TEXT_PRESSURE_DEVICES=dev-00045 HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
    NORMALISER_OTEL_ENDPOINT=http://ingest:4319 NORMALISER_OTEL_DISABLED=false \
      docker compose -f "$compose" up -d --build
    docker compose -f deploy/compose.yaml up -d --build
    device=dev-00001 stopped=dev-00042
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    for d in dev-00002 dev-00044 dev-00045; do
      curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
        -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/$d/watch"
    done
    # Someone asks the API for the watched device's readings, so they are served.
    (while true; do curl -s -o /dev/null "http://localhost:8080/api/devices/$device/readings?limit=5"; sleep 2; done) &
    asker=$!
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-00042)\" = stopped ]"
    sleep 60
    note="the plant reference pipeline on one machine"
    alerts="" also=dev-00044,dev-00045 precision=1s
    stop() { kill "$asker" 2>/dev/null || true; docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  registry)
    compose=reference/registry/compose.yaml
    # dev-03's readings stop at the store, dev-04's are refused with a reason,
    # dev-05's break their schema and dev-01's Protobuf schema gains a version,
    # all 120 s in.
    docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/registry/rules.yaml HOPWAKE_FLEET=../reference/registry/fleet.txt \
    HOPWAKE_NETWORK=hopwake-registry_default docker compose -f deploy/compose.yaml up -d --build
    device=dev-01 stopped=dev-04
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-03)\" = stopped ] && [ \"\$(\"$0\" --state dev-04)\" = stopped ]"
    sleep 30
    note="the Schema Registry scenario on one machine"
    alerts="" also=dev-05 precision=0s  # rules.yaml keeps times as given
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  sparkplug)
    compose=reference/sparkplug/compose.yaml
    # Edge node 3's pump-1 stops reaching Kafka at the host, and edge node 2
    # starts a new session that leaves pump-3's birth out, 120 s in.
    # Births are not retained: Hopwake starts before the edge nodes, so its
    # tap sees their births and can name every metric.
    docker compose -f "$compose" up -d --build mosquitto kafka
    HOPWAKE_RULES=../reference/sparkplug/rules.yaml HOPWAKE_FLEET=../reference/sparkplug/fleet.txt \
    HOPWAKE_NETWORK=hopwake-sparkplug_default docker compose -f deploy/compose.yaml up -d --build
    wait_for "the tap" sh -c "docker logs hopwake-tap-1 2>&1 | grep -q 'mqtt: watching'"
    docker compose -f "$compose" up -d --build
    device=plant/edge-1/pump-1 stopped=plant/edge-3/pump-1
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/plant%2Fedge-1%2Fpump-2/watch"
    # Both faults, not a stop seen while the host was still starting.
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state plant/edge-3/pump-1)\" = stopped ] && [ \"\$(\"$0\" --state plant/edge-2/pump-3)\" = stopped ]"
    sleep 30
    note="the Sparkplug B scenario on one machine"
    alerts="" also=plant/edge-2/pump-3 precision=1ms
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  --state) fleet_state "$2"; exit 0 ;;
  *) echo "no capture recipe for $scenario yet" >&2; exit 2 ;;
esac

go run ./cmd/guidedoc capture -scenario "$scenario" -device "$device" ${alerts:+-alerts "$alerts"} ${also:+-also "$also"} -precision "$precision" -note "$note"
uv run --quiet scripts/guide-screens.py "$scenario" device="$device" stopped="$stopped"
go run ./cmd/guidedoc render -scenario "$scenario"
[ -n "${KEEP:-}" ] || stop
echo "done: review git diff docs/guides"
exit
}
