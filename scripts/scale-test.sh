#!/usr/bin/env bash
# Fleet-scale test: what grows with the number of distinct devices, not the
# number of readings. Starts Hopwake (tap, collector, ClickHouse, journey
# service) and DEVICES simulated sensors over SITES plants, each sending one
# reading every INTERVAL over MQTT, lets every device report at least once,
# then measures for MEASURE:
#
#   - the tap's and every Hopwake container's CPU and memory, and what the tap missed;
#   - ClickHouse's disk per day, from its growth while measuring;
#   - how long one round of verdicts over the whole fleet takes (GET /api/fleet,
#     the same judging the alerter does every 30 s), and how large it is.
#
#   scripts/scale-test.sh                          1.5 million sensors, every 5 minutes
#   DEVICES=10000000 INTERVAL=5m scripts/scale-test.sh
#   KEEP=1 scripts/scale-test.sh                   leave it running afterwards
#
# Prints a Markdown table. The numbers depend on the machine: they come with
# its core count and memory.
set -uo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."
DEVICES=${DEVICES:-1500000}
SITES=${SITES:-1180}
INTERVAL=${INTERVAL:-5m}
MEASURE=${MEASURE:-10m}
TOKEN=hopwake-dev-checks
API=http://localhost:8090
secs() { python3 -c "import re,sys; s=sys.argv[1]; m=re.fullmatch(r'(\d+)([smh])',s); print(int(m[1])*{'s':1,'m':60,'h':3600}[m[2]])" "$1"; }
say() { printf '\n── %s\n' "$*"; }
ch() { docker exec hopwake-clickhouse-1 clickhouse-client -q "$1"; }
bytes() { ch "SELECT sum(bytes_on_disk) FROM system.parts WHERE database = 'hopwake' AND active"; }

# It removes Hopwake's stack and its data before it starts: refuse while one
# is running that it did not start, unless REPLACE=1.
if [ -z "${REPLACE:-}" ] && [ -n "$(docker compose -f deploy/compose.yaml ps -q 2>/dev/null)" ]; then
  echo "Hopwake is running here already; this would remove it and its data. Stop it (scripts/try.sh stop), or run with REPLACE=1." >&2
  exit 1
fi
say "Starting Hopwake and $DEVICES sensors over $SITES plants, one reading each every $INTERVAL"
scripts/try.sh stop >/dev/null
# The devices first: Hopwake joins their network.
DEVICES=$DEVICES SITES=$SITES INTERVAL=$INTERVAL docker compose -f reference/scale/compose.yaml up -d --build >/dev/null 2>&1 \
  || { echo "the devices did not start" >&2; exit 1; }
# Every round logs how long each of its steps took (HOPWAKE_SLOW_ROUND=0s).
HOPWAKE_RULES=../reference/scale/rules.yaml HOPWAKE_PROFILES=../reference/scale/profiles HOPWAKE_NETWORK=hopwake-scale_default HOPWAKE_FLEET=/dev/null \
  HOPWAKE_SLOW_ROUND=0s docker compose -f deploy/compose.yaml up -d --build >/dev/null 2>&1 || { echo "Hopwake did not start" >&2; exit 1; }
for i in $(seq 1 60); do curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" "$API/api/fleet" && break; sleep 5; done
curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" "$API/api/fleet" || { echo "the journey service is not answering:" >&2; docker logs --tail 5 hopwake-journey-1 >&2; exit 1; }
warm=$(( $(secs "$INTERVAL") + 120 ))
say "Letting every device report at least once (${warm}s)"
sleep "$warm"

say "Measuring for $MEASURE"
b0=$(bytes); t0=$SECONDS
stats=$(mktemp)
end=$(( SECONDS + $(secs "$MEASURE") ))
while [ $SECONDS -lt $end ]; do
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' hopwake-tap-1 hopwake-clickhouse-1 hopwake-journey-1 hopwake-collector-1 >>"$stats"
  sleep 20
done
b1=$(bytes); dt=$(( SECONDS - t0 ))
# The rounds of verdicts, with the journey service's memory sampled meanwhile.
( while :; do docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' hopwake-journey-1 >>"$stats"; sleep 2; done ) &
sampler=$!
rounds=()
# Rounds 30 s apart, as the alerter's: the first may read the whole window,
# the later ones only what arrived since.
for i in 1 2 3; do
  rounds+=("$(curl -s -o /dev/null -w '%{time_total} %{size_download} %{http_code}' -H "Authorization: Bearer $TOKEN" "$API/api/fleet")")
  [ "$i" = 3 ] || sleep 30
done
kill $sampler 2>/dev/null
seen=$(curl -s -H "Authorization: Bearer $TOKEN" "$API/api/fleet" | python3 -c "import json,sys; d=json.load(sys.stdin); print(d.get('devices_total', len(d['devices'])), len(d['devices']), len(d.get('groups') or []))" 2>/dev/null || echo "? ? ?")
storage=$(curl -s -H "Authorization: Bearer $TOKEN" "$API/api/storage" | python3 -c "
import json, sys
d = json.load(sys.stdin)
g = lambda b: '%.1f GiB' % (b / 2**30)
print('recording %s: %s a day, %s at full retention; ' % ('one in %d' % d['sample'] if d['sample'] > 1 else 'everything', g(d['per_day']), g(d['steady']))
      + '; '.join('one in %d: %s' % (o['n'], g(o['steady'])) for o in d['options'] if o['n'] > 1))" 2>/dev/null || echo "?")
missed=$(ch "SELECT sum(missed) FROM hopwake.tap_health WHERE ts > now() - INTERVAL $dt SECOND")
seenTap=$(ch "SELECT sum(seen) FROM hopwake.tap_health WHERE ts > now() - INTERVAL $dt SECOND")
tables=$(ch "SELECT table, formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE database = 'hopwake' AND active GROUP BY table ORDER BY sum(bytes_on_disk) DESC LIMIT 6 FORMAT TSV")

say "Results"
python3 - "$stats" "$b0" "$b1" "$dt" "$seen" "$missed" "$seenTap" "$DEVICES" "$INTERVAL" "$storage" "${rounds[@]}" <<'PY'
import sys, re, statistics, os
stats, b0, b1, dt, seen, missed, seen_tap, devices, interval, storage = sys.argv[1:11]
rounds = sys.argv[11:]
cpu, mem = {}, {}
unit = {'B': 1, 'KiB': 2**10, 'MiB': 2**20, 'GiB': 2**30}
for line in open(stats):
    if len(line.split()) < 3:
        continue  # a container that was not running then
    name, c, m = line.split()[0], line.split()[1], line.split()[2]
    cpu.setdefault(name, []).append(float(c.rstrip('%')))
    v = re.fullmatch(r'([\d.]+)(\w+)', m)
    mem.setdefault(name, []).append(float(v[1]) * unit.get(v[2], 1) / 2**20)
per_day = (int(b1) - int(b0)) / int(dt) * 86400
n, listed, groups = seen.split()
print(f"Devices: {int(devices):,} over 1,180 plants, one reading each every {interval}; measured for {int(dt)} s.")
print()
print("| | CPU, mean / max | Memory, max |")
print("| --- | --- | --- |")
for k in ['hopwake-tap-1', 'hopwake-collector-1', 'hopwake-clickhouse-1', 'hopwake-journey-1']:
    if k in cpu:
        print(f"| {k.removeprefix('hopwake-').removesuffix('-1')} | {statistics.mean(cpu[k]):.0f}% / {max(cpu[k]):.0f}% | {max(mem[k]):,.0f} MiB |")
print("(The journey service's figures include the rounds of verdicts below.)")
print()
print(f"- Readings the tap read while measuring: {int(seen_tap or 0):,}; missed: {int(missed or 0):,}.")
print(f"- ClickHouse grew {(int(b1)-int(b0))/2**20:,.0f} MiB in {int(dt)} s: about {per_day/2**30:,.1f} GiB a day.")
for r in rounds:
    t, size, code = r.split()
    if code == '000':
        print("- One round of verdicts (GET /api/fleet): no answer; the journey service had stopped (out of memory?).")
        continue
    print(f"- One round of verdicts (GET /api/fleet): {float(t):.1f} s, {int(size)/2**10:,.0f} KiB, HTTP {code}.")
print(f"- Devices judged: {n}; listed, with trouble: {listed}; plants: {groups}.")
print(f"- The fleet page's storage estimate: {storage}.")
print(f"- Sampling: TAP_SAMPLE={os.environ.get('TAP_SAMPLE', '1')}.")
PY
echo
echo "Each round's steps, as the journey service logged them (the alerter's rounds too):"
docker logs hopwake-journey-1 2>&1 | grep "a round of verdicts" | sed 's/^[0-9/]* [0-9:]* project [^:]*: /  /' | tail -8
echo
echo "Largest tables:"
echo "$tables" | sed 's/^/  /'
rm -f "$stats"
if [ -z "${KEEP:-}" ]; then
  docker compose -f reference/scale/compose.yaml down -v >/dev/null 2>&1
  docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1
fi
exit
}
