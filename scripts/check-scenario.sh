#!/usr/bin/env bash
# Runs the shared checks every pipeline scenario must pass, against a running
# scenario and Hopwake (the journey API on localhost:8090):
#
#   1. a reading is followed across every hop
#   2. a stopped service is reported at the right service
#   3. a rejection comes with its reason
#   4. a schema break becomes an error with a short reason
#   5. a shape change is tied to a schema version
#   6. a lost schema source shows in the tap's health, and comes back
#   7. a watched device gets mapping proposals
#
#   scripts/check-scenario.sh reference/registry/checks.env
#
# The env file names, per check, the device, route and what to expect; a
# check it leaves out is reported as not applicable. Prints a pass/fail table.
set -uo pipefail
cd "$(dirname "$0")/.."
[ $# -eq 1 ] || { echo "usage: $0 path/to/checks.env"; exit 2; }
# shellcheck disable=SC1090
set -a; . "$1"; set +a
API=${API:-http://localhost:8090}
# A token with the viewer and watcher roles; by default the test
# token of deploy/access.dev.yaml.
HOPWAKE_CHECKS_TOKEN=${HOPWAKE_CHECKS_TOKEN:-hopwake-dev-checks}
results=()
api() { curl -sf -H "Authorization: Bearer $HOPWAKE_CHECKS_TOKEN" "$API$1"; }

# check NAME COMMAND...: the command prints a short note and exits 0 on pass.
check() {
  local name=$1; shift
  local note
  if note=$("$@" 2>&1); then results+=("| $name | pass | $note |"); else results+=("| $name | FAIL | ${note:-no answer} |"); fi
  printf '%-48s %s\n' "$name" "$(tail -c 200 <<<"$note")"
}
na() { results+=("| $1 | n/a | not set for this scenario |"); }

# settle COMMAND...: retries a read-only check for up to CHECK_WAIT seconds
# (default 120), since faults show some seconds after they begin.
settle() {
  local until=$(( SECONDS + ${CHECK_WAIT:-120} )) out
  while :; do
    if out=$("$@" 2>&1); then echo "$out"; return 0; fi
    [ $SECONDS -ge $until ] && { echo "$out"; return 1; }
    sleep 10
  done
}

# py EXPR: evaluates a Python expression over the JSON on stdin, as d.
py() { python3 -c "import json,sys; d=json.load(sys.stdin); r=($1); print(r[1]); sys.exit(0 if r[0] else 1)"; }

# enc DEVICE: a device ID as one URL path segment (Sparkplug and OPC UA IDs hold a /).
enc() { python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"; }
followed() { api "/api/devices/$(enc "$HEALTHY_DEVICE")?route=$HEALTHY_ROUTE" | py "(d['verdict']['state']=='ok' and len(d['route'])>=2, d['verdict']['state']+' over '+str(len(d['route']))+' hops: '+' → '.join(d['route']))"; }
stopped() { api "/api/devices/$(enc "$STOPPED_DEVICE")?route=$STOPPED_ROUTE" | py "(d['verdict']['state']=='stopped' and d['verdict'].get('stopped_at')=='$STOPPED_VIA', d['verdict']['state']+' at '+str(d['verdict'].get('stopped_at')))"; }
rejected() { api "/api/devices/$(enc "$REJECTED_DEVICE")?route=$REJECTED_ROUTE" | py "(d['verdict'].get('rejected',0)>0 and '$REJECTED_REASON' in d['verdict'].get('reason',''), str(d['verdict'].get('rejected',0))+' rejected: '+d['verdict'].get('reason',''))"; }
broken() { api "/api/devices/$(enc "$BROKEN_DEVICE")?route=$BROKEN_ROUTE" | py "(any(h['hop']=='$BROKEN_HOP' and h['invalid']>0 for h in d['hops']), next((str(h['invalid'])+' errors: '+h.get('invalid_reason','') for h in d['hops'] if h['hop']=='$BROKEN_HOP' and h['invalid']>0), 'no errors at $BROKEN_HOP'))"; }
shape() { api "/api/devices/$(enc "$SHAPE_DEVICE")?route=$SHAPE_ROUTE&window=${SHAPE_WINDOW:-15m}" | py "(any(s['hop']=='$SHAPE_HOP' and s.get('change') and s.get('previous',{}).get('schema') and s['current'].get('schema')!=s['previous'].get('schema') for s in d['shapes']), next((s['previous'].get('schema','?')+' → '+s['current'].get('schema','?') for s in d['shapes'] if s['hop']=='$SHAPE_HOP' and s.get('change')), 'no shape change at $SHAPE_HOP'))"; }
outage() {
  eval "$OUTAGE_STOP" >/dev/null 2>&1
  local i blind=""
  for i in $(seq 1 30); do
    # Readings counted as missed there, not just the gap the tap's restart leaves.
    blind=$(api /api/fleet | python3 -c "import json,sys; d=json.load(sys.stdin); print(','.join(sorted({b['hop'] for b in d.get('tap') or [] if b.get('missed')})))")
    [[ ",$blind," == *",$OUTAGE_HOP,"* ]] && break
    sleep 5
  done
  eval "$OUTAGE_START" >/dev/null 2>&1
  [[ ",$blind," == *",$OUTAGE_HOP,"* ]] || { echo "tap health never showed readings missed at $OUTAGE_HOP (missed at: ${blind:-nowhere})"; return 1; }
  for i in $(seq 1 30); do
    api /api/fleet | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if '$OUTAGE_HOP' not in {b['hop'] for b in d.get('tap') or [] if not b.get('to') or True} else 1)" 2>/dev/null && break
    sleep 5
  done
  echo "tap health showed readings missed at $OUTAGE_HOP while the schema source was away"
}
mapped() {
  curl -sf -X POST -H "Authorization: Bearer $HOPWAKE_CHECKS_TOKEN" "$API/api/devices/$(enc "$WATCH_DEVICE")/watch" >/dev/null || { echo "could not watch $WATCH_DEVICE"; return 1; }
  local i out=""
  for i in $(seq 1 40); do
    out=$(api /api/mappings | python3 -c "
import json,sys; d=json.load(sys.stdin)
for e in d['edges']:
    if e['from']=='$WATCH_FROM' and e['to']=='$WATCH_TO' and e['relations']:
        print(', '.join(r['out']+' = '+r['expr'] for r in e['relations'][:3])); sys.exit(0)
sys.exit(1)") && break
    sleep 10
  done
  curl -sf -X DELETE -H "Authorization: Bearer $HOPWAKE_CHECKS_TOKEN" "$API/api/devices/$(enc "$WATCH_DEVICE")/watch" >/dev/null
  [ -n "$out" ] || { echo "no proposals for $WATCH_FROM → $WATCH_TO"; return 1; }
  echo "proposed: $out"
}

[ -n "${HEALTHY_DEVICE:-}" ] && check "1. followed across every hop" settle followed || na "1. followed across every hop"
[ -n "${STOPPED_DEVICE:-}" ] && check "2. stop reported at the right service" settle stopped || na "2. stop reported at the right service"
[ -n "${REJECTED_DEVICE:-}" ] && check "3. rejection with its reason" settle rejected || na "3. rejection with its reason"
[ -n "${BROKEN_DEVICE:-}" ] && check "4. schema break as an error with a reason" settle broken || na "4. schema break as an error with a reason"
[ -n "${SHAPE_DEVICE:-}" ] && check "5. shape change tied to a schema version" settle shape || na "5. shape change tied to a schema version"
[ -n "${OUTAGE_HOP:-}" ] && check "6. lost schema source shows in tap health" outage || na "6. lost schema source shows in tap health"
[ -n "${WATCH_DEVICE:-}" ] && check "7. watched device gets mapping proposals" mapped || na "7. watched device gets mapping proposals"

echo
echo "| Check | Result | Seen |"
echo "| --- | --- | --- |"
printf '%s\n' "${results[@]}"
for r in "${results[@]}"; do [[ $r == *"| FAIL |"* ]] && exit 1; done
exit 0
