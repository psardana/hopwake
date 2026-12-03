#!/usr/bin/env bash
# Fleet-scale demo: the tap at fleet scale over mutual TLS, AWS IoT Core and Azure
# IoT Hub pipelines, and Sparkplug B, each with the shared checks.
#
#   scripts/demo-fleet-scale.sh             walk through it, pausing between steps
#   scripts/demo-fleet-scale.sh --no-pause  run straight through (about 25 minutes)
#   scripts/demo-fleet-scale.sh --stop      stop everything
#
# Step 3 runs Microsoft's Event Hubs emulator, which starts only once its
# licence is accepted: run with ACCEPT_EULA=Y to include it. The real-cloud
# runs (scripts/cloud-aws.sh, scripts/cloud-azure.sh) cost money and are not
# part of the demo. Step 1 uses the mqtt-kafka scenario's Protobuf rig
# ($HOPWAKE_PRIVATE_SCENARIO/qa) when it is on this machine, else reference/qa/protobuf.
set -uo pipefail
cd "$(dirname "$0")/.."
PRIVATE=${HOPWAKE_PRIVATE_SCENARIO:-scenarios/private}

HOP=(docker compose -f deploy/compose.yaml)
PAUSE=1
for arg in "$@"; do
  case "$arg" in
    --no-pause) PAUSE=0 ;;
    --stop)
      "${HOP[@]}" down -v --remove-orphans
      for s in aws azure sparkplug; do ACCEPT_EULA=N docker compose -f "reference/$s/compose.yaml" down -v --remove-orphans; done
      QA_SIM=x QA_PROTOS=. QA_DIR=. QA_FILTER=x docker compose -f reference/qa/compose.yaml -f reference/qa/compose.protobuf.yaml --profile two-taps down -v
      exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
step() { bold "── $*"; }
wait_key() { if [ "$PAUSE" = 1 ]; then read -r -p "Press Enter to continue… " _; fi; }
api() { curl -sf -H 'Authorization: Bearer hopwake-dev-checks' "http://localhost:8090$1"; }
# wait_for SECONDS PATH TEXT: until the API answer at PATH contains TEXT.
wait_for() { local i; for i in $(seq 1 $(( $1 / 5 ))); do api "$2" 2>/dev/null | grep -q "$3" && return 0; sleep 5; done; echo "  (gave up waiting for $3)"; return 1; }
quiet() { "$@" 2>&1 | grep -E '^(ERROR|Error)|failed to solve' || true; }

# scenario NAME: starts reference/NAME and Hopwake beside it; extra
# variables for Hopwake's tap come from the environment of the call.
scenario() {
  local name=$1
  "${HOP[@]}" down -v --remove-orphans >/dev/null 2>&1
  for s in aws azure sparkplug; do ACCEPT_EULA=N docker compose -f "reference/$s/compose.yaml" down -v --remove-orphans >/dev/null 2>&1; done
  quiet docker compose -f "reference/$name/compose.yaml" up -d --build --quiet-pull
  HOPWAKE_RULES="../reference/$name/rules.yaml" HOPWAKE_FLEET="../reference/$name/fleet.txt" HOPWAKE_NETWORK="hopwake-${name}_default" \
    quiet "${HOP[@]}" up -d --build --quiet-pull
}

RIG=reference/qa/protobuf
[ -f $PRIVATE/qa/env ] && RIG=$PRIVATE/qa

step "1. The tap at fleet scale, over mutual TLS"
echo "Devices and the tap sign in to the broker with their own certificates. The tap's may only read;"
echo "a client without one, or with one from another CA, is turned away. Then one tap reads 20,000"
echo "Protobuf messages a second on each of MQTT and Kafka: every reading, and one in ten followed."
scripts/qa-tap.sh --mtls --protobuf "$RIG" --rights | grep -E 'mTLS|MQTT:|Kafka:'
QA_STEPS='^(20k|20k sampled)$' scripts/qa-tap.sh --mtls --protobuf "$RIG" | sed -n '/^| Step/,$p'
QA_SIM=x QA_PROTOS=. QA_DIR=. QA_FILTER=x docker compose -f reference/qa/compose.yaml -f reference/qa/compose.protobuf.yaml --profile two-taps down -v >/dev/null 2>&1
rm -f "$RIG/.sim-step.yaml"
wait_key

step "2. AWS IoT Core: a rule into Kinesis, and a Lambda-like consumer"
echo "The tap reads the broker and the Kinesis stream (kinesis-mock here). Faults from 120 s: the rule"
echo "stops passing dev-00003 on, and the consumer drops dev-00004."
TAP_KINESIS_REGION=us-east-1 TAP_KINESIS_ENDPOINT=http://kinesis:4568 AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local scenario aws
echo "Open http://localhost:8090. Waiting for the faults to show…"
wait_for 330 "/api/devices/dev-00003?route=all" '"stopped_at":"iot-rule"'
scripts/check-scenario.sh reference/aws/checks.env | sed -n '/^| Check/,$p'
wait_key

if [ "${ACCEPT_EULA:-}" = Y ]; then
  step "3. Azure IoT Hub: routing to Event Hubs, and a Function-like consumer"
  echo "The route stand-in delivers to the Event Hubs emulator as real routing does: no record key, IoT"
  echo "Hub's system properties AMQP-encoded, which the tap reads as text. Faults from 120 s: the route"
  echo "stops delivering dev-00003, and the consumer drops dev-00004."
  EH="Endpoint=sb://eventhubs;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
  TAP_KAFKA=eventhubs:9092 TAP_KAFKA_SASL=PLAIN TAP_KAFKA_USER='$ConnectionString' TAP_KAFKA_PASSWORD="$EH" scenario azure
  echo "Waiting for the faults to show…"
  wait_for 330 "/api/devices/dev-00003?route=all" '"stopped_at":"iothub-route"'
  scripts/check-scenario.sh reference/azure/checks.env | sed -n '/^| Check/,$p'
else
  step "3. Azure IoT Hub (skipped: run with ACCEPT_EULA=Y to accept the Event Hubs emulator's licence)"
fi
wait_key

step "4. Sparkplug B: edge nodes, births and a host application"
echo "Births name the metrics of later data. Faults from 120 s: edge-2 starts a new session without"
echo "pump-3's birth, so pump-3's data carries aliases no birth defined; the host drops edge-3/pump-1."
scenario sparkplug
# A read-only tap never asks for a rebirth, so let it see the births: start
# the edge nodes again once Hopwake is up (their faults count from then).
sleep 10
docker compose -f reference/sparkplug/compose.yaml restart edge-nodes >/dev/null 2>&1
echo "Waiting for the faults to show…"
wait_for 330 "/api/devices/plant%2Fedge-3%2Fpump-1?route=data" '"stopped_at":"host"'
scripts/check-scenario.sh reference/sparkplug/checks.env | sed -n '/^| Check/,$p'
api /api/fleet | python3 -c '
import json, sys
u = json.load(sys.stdin).get("unrouted") or []
print("  message types no channel takes: " + (", ".join(x["type"] for x in u) or "none (births and deaths are in ignore_types)"))'
wait_key

step "5. The same pipelines on the real clouds"
echo "scripts/cloud-aws.sh up | run | down and scripts/cloud-azure.sh up | run | down create the cloud"
echo "half of steps 2 and 3, run the checks against it with read-only rights for the tap, and delete"
echo "it all again, tagged app=hopwake. They cost money: estimate first, and run them on purpose."

bold "Done. Stop everything with: scripts/demo-fleet-scale.sh --stop"
