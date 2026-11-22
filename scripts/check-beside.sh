#!/usr/bin/env bash
# Checks that Hopwake's tap does not change how a pipeline behaves: for each
# source the tap reads, a probe publishes as the pipeline's own publishers do
# (reference/beside), with the tap running and again with it stopped, and
# compares how long a publish takes and how it ends. A tap that only reads
# can still change a pipeline: a subscription can make a failing publish wait
# for its timeout instead of failing at once (NATS, ADR 0042).
#
#   scripts/check-beside.sh <scenario>     plant, rabbitmq, nats or pubsub
#
# Starts the scenario and Hopwake with scripts/try.sh, probes, prints a table
# and stops everything. A row is "changed" when, with the tap running, the
# 99th percentile is over twice and 20 ms more than without it, or a publish
# ends differently. The probe's readings name the device hopwake-probe.
set -uo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."
s=${1:?usage: scripts/check-beside.sh <scenario>}
N=${PROBE_N:-100}
TIMEOUT=${PROBE_TIMEOUT:-2s}

case $s in
  plant)    net=hopwake-reference_default
            probes=("mqtt tcp://mosquitto:1883 plant/probe/hopwake-probe/telemetry" "kafka kafka:29092 telemetry.raw") ;;
  rabbitmq) net=hopwake-rabbitmq_default
            probes=("rabbitmq amqp://app:app@rabbitmq:5672/ telemetry plant.probe.hopwake-probe") ;;
  nats)     net=hopwake-nats_default
            # A JetStream publish on a subject only the tap subscribes to, no
            # stream takes, and nothing else reads: with the tap it waits for
            # its timeout, without it fails at once. Harmless while only core
            # publishers write there, as the rules file says; a reason never to
            # read such a subject where JetStream publishers write (ADR 0042).
            # And one on a subject a stream takes: the stream answers either way.
            probes=("nats nats://app:app@nats:4222 rejected.readings.hopwake-probe" "nats nats://app:app@nats:4222 readings.s1.hopwake-probe") ;;
  pubsub)   net=hopwake-pubsub_default
            probes=("pubsub hopwake-local telemetry") ;;
  *) echo "no probes for $s" >&2; exit 2 ;;
esac

echo "Starting $s and Hopwake…"
scripts/try.sh "$s" >/dev/null || { echo "could not start $s" >&2; exit 1; }
docker build -q -t hopwake-beside -f reference/go.Dockerfile --build-arg CMD=beside . >/dev/null

probe() { # probe <kind> <url> <target> [key]
  docker run --rm --network "$net" -e PUBSUB_EMULATOR_HOST=pubsub:8085 hopwake-beside \
    -kind "$1" -url "$2" -target "$3" ${4:+-key "$4"} -n "$N" -timeout "$TIMEOUT"
}

rows=()
changed=0
for p in "${probes[@]}"; do
  # shellcheck disable=SC2086
  set -- $p
  with=$(probe "$@")
  docker stop hopwake-tap-1 >/dev/null
  sleep 3
  without=$(probe "$@")
  docker start hopwake-tap-1 >/dev/null
  sleep 5
  row=$(python3 - "$with" "$without" <<'PY'
import json, sys
w, wo = json.loads(sys.argv[1]), json.loads(sys.argv[2])
errs = lambda r: ", ".join(f"{k} ({v})" for k, v in sorted(r["errors"].items())) or "none"
changed = (w["p99_ms"] > 2 * wo["p99_ms"] and w["p99_ms"] > wo["p99_ms"] + 20) or sorted(w["errors"]) != sorted(wo["errors"])
print(f'| {w["kind"]} | {w["target"]} | {w["p50_ms"]:.1f} / {w["p99_ms"]:.1f} | {wo["p50_ms"]:.1f} / {wo["p99_ms"]:.1f} | {errs(w)} | {errs(wo)} | {"changed" if changed else "same"} |')
PY
)
  rows+=("$row")
  [[ $row == *"| changed |" ]] && changed=1
done
scripts/try.sh stop >/dev/null

echo
echo "| Source | Published to | With the tap, ms (p50 / p99) | Without, ms | Errors with | Errors without | |"
echo "| --- | --- | --- | --- | --- | --- | --- |"
printf '%s\n' "${rows[@]}"
exit $changed
exit
}
