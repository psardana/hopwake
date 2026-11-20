#!/usr/bin/env bash
# Phase 5 demo: one command for every check, device kinds and channels,
# devices behind a gateway, aggregated outputs judged against what their
# devices sent, and a pipeline that writes through a schema registry.
#
#   scripts/demo-phase-5.sh             walk through it, pausing between steps
#   scripts/demo-phase-5.sh --no-pause  run straight through (about 15 minutes)
#   scripts/demo-phase-5.sh --stop      stop everything
#
# Steps 3 and 4 use the energy-storage scenario (scenarios/ems), which is local to
# one machine and not part of this repository; without it they are skipped.
set -uo pipefail
cd "$(dirname "$0")/.."

REG=(docker compose -f reference/registry/compose.yaml)
HOP=(docker compose -f deploy/compose.yaml)
SC=(docker compose -f scenarios/ems/compose.yaml)
PAUSE=1
for arg in "$@"; do
  case "$arg" in
    --no-pause) PAUSE=0 ;;
    --stop) "${HOP[@]}" down -v; "${REG[@]}" down -v; [ -f scenarios/ems/compose.yaml ] && "${SC[@]}" down -v; exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
step() { bold "── $*"; }
wait_key() { if [ "$PAUSE" = 1 ]; then read -r -p "Press Enter to continue… " _; fi; }
api() { curl -sf -H 'Authorization: Bearer hopwake-dev-checks' "http://localhost:8090$1"; }
# wait_until SECONDS PATH EXPR: until a Python expression over the API answer d is true.
wait_until() { local i; for i in $(seq 1 $(( $1 / 5 ))); do api "$2" 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if ($3) else 1)" 2>/dev/null && return 0; sleep 5; done; echo "  (gave up waiting)"; return 1; }
# wait_for SECONDS PATH TEXT: until the API answer at PATH contains TEXT.
wait_for() { local i; for i in $(seq 1 $(( $1 / 5 ))); do api "$2" 2>/dev/null | grep -q "$3" && return 0; sleep 5; done; echo "  (gave up waiting for $3)"; return 1; }

step "1. Every check, one command"
echo "Format, modules, vet, tests with and without the race detector, the page, scripts, Compose files,"
echo "blocked words, and every hook in every language."
scripts/ci.sh
wait_key

step "2. A pipeline that writes through a schema registry"
echo "Devices write Avro and Protobuf framed with schema IDs; the tap reads each schema once from the"
echo "Confluent Schema Registry. Faults from 120 s: dev-03 dropped, dev-04 refused, dev-05 unknown schema,"
echo "and every device moves to a new schema version."
"${HOP[@]}" down -v --remove-orphans >/dev/null 2>&1
[ -f scenarios/ems/compose.yaml ] && "${SC[@]}" down >/dev/null 2>&1
"${REG[@]}" down -v --remove-orphans >/dev/null 2>&1
"${REG[@]}" build --quiet >/dev/null 2>&1 || "${REG[@]}" build --quiet 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
"${REG[@]}" up -d --quiet-pull 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
HOPWAKE_RULES=../reference/registry/rules.yaml HOPWAKE_FLEET=../reference/registry/fleet.txt HOPWAKE_NETWORK=hopwake-registry_default \
  "${HOP[@]}" up -d --build --quiet-pull 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
echo "Open http://localhost:8090. Waiting for the faults to show…"
wait_for 300 "/api/devices/dev-03?route=avro" '"stopped_at":"store"'
scripts/check-scenario.sh reference/registry/checks.env | sed -n '/^| Check/,$p'
wait_key

if [ -f scenarios/ems/compose.yaml ]; then
  step "3. Device kinds, channels, and devices behind a gateway (energy-storage scenario)"
  echo "Energy controllers expect measurements, status and, once they have one, wallbox values; each"
  echo "wallbox is judged on its own behind its controller. Faults from 150 s: wallbox routing lost,"
  echo "EMS0000036 offline, EMS0000037's wallbox offline, and the measurement faults of Phase 4."
  "${HOP[@]}" down -v --remove-orphans >/dev/null 2>&1
  "${REG[@]}" down -v >/dev/null 2>&1
  export HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 BRIDGE_FAULT_DROP_DEVICES=EMS0000042 \
    TSDB_FAULT_SKIP_SYSTEMS=100046 ROUTER_FAULT_UNROUTE_TYPES=ems.wallbox FAULT_AFTER=150s
  "${SC[@]}" down -v --remove-orphans >/dev/null 2>&1
  # A package download can fail once; try the build again before starting.
  "${SC[@]}" build --quiet >/dev/null 2>&1 || "${SC[@]}" build --quiet 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
  "${SC[@]}" up -d --quiet-pull 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
  HOPWAKE_ACCESS_FILE=../scenarios/ems/access.yaml HOPWAKE_RULES=../scenarios/ems/rules.yaml HOPWAKE_PROTOS=../scenarios/ems/protos HOPWAKE_PROFILES=../scenarios/ems/profiles \
    HOPWAKE_FLEET=../scenarios/ems/fleet.txt HOPWAKE_NETWORK=hopwake-ems_default \
    "${HOP[@]}" up -d --build --quiet-pull 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true
  echo "Waiting for the faults to show…"
  wait_until 480 /api/fleet 'any(x.get("behind_silent") for x in d["devices"]) and any(x["device"] == "WBEMS0000037" and x["state"] == "silent" for x in d["devices"])'
  api /api/fleet | python3 -c '
import json, sys
d = json.load(sys.stdin)
print("  kinds: " + ", ".join(k["name"] for k in d["kinds"]))
for r in d["routes"]:
    name = r["name"]
    on = [c for x in d["devices"] for c in x.get("channels") or [] if c["route"] == name]
    bad = [c for c in on if c["state"] in ("stopped", "silent")]
    print("  channel %s: %d devices, %d stopped or silent" % (name, len(on), len(bad)))
for x in d["devices"]:
    if x["device"] in ("EMS0000036", "WBEMS0000036", "WBEMS0000037"):
        line = "  %s: %s" % (x["device"], x["state"])
        if x.get("parent"):
            line += " behind " + x["parent"]
        if x.get("behind_silent"):
            line += ", its gateway is silent too"
        print(line)'
  wait_key

  step "4. Daily totals judged against what each system sent (a day is a minute here)"
  wait_until 300 "/api/windows?window=15m" 'len(d["absent"]) >= 6'
  api "/api/windows?window=15m" | python3 -c '
import json, sys
from datetime import datetime
d = json.load(sys.stdin)
short = [w for w in d["windows"] if w.get("short")]
print("  %d slices; %d built from too few readings, e.g.:" % (len(d["windows"]), len(short)))
for w in short[:3]:
    at = datetime.fromisoformat(w["start"].replace("Z", "+00:00")).astimezone().strftime("%H:%M")
    print("    system %s, %s: %d of %d readings" % (w["key"], at, w["inputs"], w["expected"]))
print("  systems that stopped getting slices: " + ", ".join("%s (%s)" % (a["key"], a["device"]) for a in d["absent"]))'
  wait_key
else
  step "3 and 4. (The energy-storage scenario is not on this machine; skipped.)"
fi

bold "Done. The tap at energy-storage fleet scale: scripts/qa-tap.sh --protobuf scenarios/ems/qa (about 10 minutes)."
bold "Stop everything with: scripts/demo-phase-5.sh --stop"
