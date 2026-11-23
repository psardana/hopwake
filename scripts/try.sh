#!/usr/bin/env bash
# Try Hopwake on a pipeline like yours, on this machine: starts one of the
# reference pipelines with its faults planted, starts Hopwake beside it,
# waits until the faults have begun and prints what Hopwake says.
#
#   scripts/try.sh                  list the pipelines
#   scripts/try.sh <pipeline>       start one (stops any other first)
#   scripts/try.sh stop             stop everything this started
#
# Needs Docker with Compose. The pipeline and Hopwake keep running until
# `scripts/try.sh stop`; the page is at http://localhost:8090.
set -euo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."

API=http://localhost:8090
TOKEN=hopwake-dev-checks
PIPELINES="mqtt-kafka plant registry sparkplug lorawan edge sinks rabbitmq nats pubsub dataflow http-coap plants stores opcua aws azure"

describe() {
  case $1 in
    mqtt-kafka) echo "Protobuf over MQTT 5, a bridge, Kafka, services in Java, Python, Rust, .NET and Node (10 hops, ~6 GB)" ;;
    plant)      echo "JSON over MQTT 3.1.1, Kafka, a normaliser, an aggregator, Postgres and an API (~3 GB)" ;;
    registry)   echo "Avro and Protobuf on Kafka with a Confluent Schema Registry (~3 GB)" ;;
    sparkplug)  echo "Sparkplug B edge nodes, births and aliases, a host writing Kafka (~3 GB)" ;;
    lorawan)    echo "LoRaWAN sensors, gateways and a ChirpStack network server (~2 GB)" ;;
    edge)       echo "Edge gateways that keep readings while they cannot send (~2 GB)" ;;
    sinks)      echo "Kafka Connect's JDBC and S3 sinks and a Flink job, no hooks (~5 GB)" ;;
    rabbitmq)   echo "RabbitMQ topic exchanges, an ingest worker and a store that refuses with a reason (~2 GB)" ;;
    nats)       echo "NATS subjects, a queue group, a JetStream stream and a store that refuses with a reason (~2 GB)" ;;
    pubsub)     echo "Google Cloud Pub/Sub (Google's emulator), a filtered subscription and a dead-letter topic (~2 GB)" ;;
    dataflow)   echo "Pub/Sub, a Dataflow job and BigQuery (emulators, Beam's direct runner), BigQuery's refusals dead-lettered (~3 GB)" ;;
    http-coap)  echo "Devices posting over HTTP and CoAP to an ingest service that marks and forwards each reading (~2 GB)" ;;
    plants)     echo "Twelve plants of 40 sensors; one plant's link is cut, and it gets one verdict and one alert (~2 GB)" ;;
    stores)     echo "A warehouse and Azure Data Explorer (Microsoft's emulator) that take readings by themselves (~4 GB)" ;;
    opcua)      echo "Two OPC UA controllers (Microsoft's OPC PLC) behind a gateway to MQTT (~2 GB)" ;;
    aws)        echo "Shaped like AWS IoT Core into Kinesis (kinesis-mock), a function (~2 GB)" ;;
    azure)      echo "Shaped like Azure IoT Hub into Event Hubs (the Event Hubs emulator), a function (~3 GB)" ;;
    *) return 1 ;;
  esac
}

usage() {
  echo "Try Hopwake on a pipeline like yours: scripts/try.sh <pipeline>"
  echo
  local q
  for q in $PIPELINES; do printf '  %-11s %s\n' "$q" "$(describe "$q")"; done
  echo
  echo "Each starts with faults planted a minute in; scripts/try.sh stop stops it."
}

stop_all() {
  docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1 || true
  docker compose -f reference/compose.yaml down -v >/dev/null 2>&1 || true
  local q
  for q in $PIPELINES; do
    # The azure compose file will not load without ACCEPT_EULA; stopping runs no emulator.
    [ -f "reference/$q/compose.yaml" ] && ACCEPT_EULA=Y docker compose -f "reference/$q/compose.yaml" down -v >/dev/null 2>&1 || true
  done
}

hook_env=(HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090)
LOG=${TMPDIR:-/tmp}/hopwake-try.log
: > "$LOG"
quiet() { # quiet COMMAND...: run it into the log; on failure show the log's end
  "$@" >>"$LOG" 2>&1 || { echo "failed: $*" >&2; tail -20 "$LOG" >&2; exit 1; }
}
hopwake() { # hopwake [VAR=value ...]: Hopwake beside the pipeline
  quiet env "$@" docker compose -f deploy/compose.yaml up -d --build
}
rules_for() { # rules_for <pipeline>: Hopwake's settings for a pipeline in reference/<pipeline>
  echo "HOPWAKE_RULES=../reference/$1/rules.yaml HOPWAKE_FLEET=../reference/$1/fleet.txt HOPWAKE_NETWORK=hopwake-$1_default"
}

p=${1:-}
case $p in
  ""|-h|--help) usage; exit 0 ;;
  stop) stop_all; echo "stopped"; exit 0 ;;
esac
describe "$p" >/dev/null || { echo "no pipeline called $p" >&2; usage >&2; exit 2; }
if [ "$p" = stores ] && [ "${ACCEPT_EULA:-}" != Y ]; then
  echo "The stores pipeline runs Microsoft's Azure Data Explorer emulator, which starts only once you accept its licence:" >&2
  echo "  https://aka.ms/adx.emulator.license — then run: ACCEPT_EULA=Y scripts/try.sh stores" >&2
  exit 2
fi
if [ "$p" = azure ] && [ "${ACCEPT_EULA:-}" != Y ]; then
  echo "The azure pipeline runs Microsoft's Event Hubs emulator, which starts only once you accept its licence:" >&2
  echo "  https://github.com/Azure/azure-event-hubs-emulator-installer — then run: ACCEPT_EULA=Y scripts/try.sh azure" >&2
  exit 2
fi

echo "Starting the $p pipeline: $(describe "$p")"
stop_all
# Hopwake's images first: the faults begin a minute after the pipeline
# starts, and a first build takes longer than that.
quiet docker compose -f deploy/compose.yaml build
fault=60
case $p in
  plant)
    quiet env "${hook_env[@]}" DEVICES=48 INTERVAL=1s BRIDGE_FAULT_DEVICES=dev-00042 BRIDGE_FAULT_DROP=1 BRIDGE_FAULT_AFTER=60s \
      FIRMWARE_RENAME_DEVICES=dev-00043 FIRMWARE_RENAME_AFTER=60s NORMALISER_FAULT_KELVIN_DEVICES=dev-00044 \
      FIRMWARE_TEXT_PRESSURE_DEVICES=dev-00045 NORMALISER_OTEL_ENDPOINT=http://ingest:4319 NORMALISER_OTEL_DISABLED=false \
      docker compose -f reference/compose.yaml up -d --build
    hopwake ;;
  mqtt-kafka)
    quiet env "${hook_env[@]}" BRIDGE_FAULT_DROP_DEVICES=SN00000042 SERIES_FAULT_SKIP_ASSETS=100046 FAULT_AFTER=60s \
      docker compose -f reference/mqtt-kafka/compose.yaml up -d --build
    # shellcheck disable=SC2046
    hopwake $(rules_for mqtt-kafka) HOPWAKE_PROTOS=../reference/mqtt-kafka/protos HOPWAKE_PROFILES=../reference/mqtt-kafka/profiles ;;
  sparkplug)
    # Births are not retained: Hopwake starts before the edge nodes so the
    # tap sees their births and can name every metric.
    quiet env "${hook_env[@]}" FAULT_AFTER=60s docker compose -f reference/sparkplug/compose.yaml up -d --build mosquitto kafka
    # shellcheck disable=SC2046
    hopwake $(rules_for sparkplug)
    until docker logs hopwake-tap-1 2>&1 | grep -q 'mqtt: watching'; do sleep 2; done
    quiet env "${hook_env[@]}" FAULT_AFTER=60s docker compose -f reference/sparkplug/compose.yaml up -d --build ;;
  aws)
    quiet env "${hook_env[@]}" FAULT_AFTER=60s docker compose -f reference/aws/compose.yaml up -d --build
    # shellcheck disable=SC2046
    hopwake $(rules_for aws) TAP_KINESIS_REGION=us-east-1 TAP_KINESIS_ENDPOINT=http://kinesis:4568 \
      AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local ;;
  azure)
    quiet env "${hook_env[@]}" ACCEPT_EULA=Y FAULT_AFTER=60s docker compose -f reference/azure/compose.yaml up -d --build
    # The emulator's fixed development connection string, the same for everyone.
    # shellcheck disable=SC2046
    hopwake $(rules_for azure) TAP_KAFKA=eventhubs:9092 TAP_KAFKA_SASL=PLAIN 'TAP_KAFKA_USER=$ConnectionString' \
      "TAP_KAFKA_PASSWORD=Endpoint=sb://eventhubs;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" ;;
  edge)
    fault=150 # 60 s in, gw-2's uplink goes down for a minute, then sends what it kept
    quiet env "${hook_env[@]}" FAULT_AFTER=60s OUTAGE=1m BUFFER=30 docker compose -f reference/edge/compose.yaml up -d --build
    # shellcheck disable=SC2046
    hopwake $(rules_for edge) ;;
  *)
    extra=()
    if [ "$p" = sinks ]; then
      fault=120 # Kafka Connect and Flink take a minute to start
      extra=(HOPWAKE_VERIFY_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse)
    fi
    [ "$p" = rabbitmq ] && extra=(TAP_RABBITMQ=amqp://hopwake-tap:hopwake-tap@rabbitmq:5672/)
    [ "$p" = nats ] && extra=(TAP_NATS=nats://hopwake-tap:hopwake-tap@nats:4222)
    [ "$p" = pubsub ] && extra=(TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085)
    if [ "$p" = dataflow ]; then
      fault=120 # the job takes a while to start on the direct runner
      extra=(TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085 "HOPWAKE_STORE_BIGQUERY=project=hopwake-local;endpoint=http://bigquery:9050")
    fi
    [ "$p" = opcua ] && extra=(HOPWAKE_OPCUA_PASSWORD=hopwake-tap)
    if [ "$p" = stores ]; then
      fault=150 # the emulator takes a while to start
      # EXPLORER_URL: the emulator on another (x86-64) machine, instead of here.
      [ -n "${EXPLORER_URL:-}" ] && export EXPLORER_HERE=0
      extra=(HOPWAKE_STORE_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse "HOPWAKE_STORE_ADX=Data Source=${EXPLORER_URL:-http://explorer:8080}")
    fi
    quiet env "${hook_env[@]}" FAULT_AFTER=60s docker compose -f "reference/$p/compose.yaml" up -d --build
    # shellcheck disable=SC2046
    hopwake $(rules_for "$p") ${extra[@]+"${extra[@]}"} ;;
esac
started=$SECONDS

printf 'Waiting for Hopwake'
until curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" "$API/api/fleet"; do
  for c in journey tap; do
    if [ "$(docker inspect -f '{{.State.Status}}' "hopwake-$c-1" 2>/dev/null)" = exited ]; then
      echo; echo "Hopwake's $c stopped:" >&2; docker logs --tail 5 "hopwake-$c-1" >&2; exit 1
    fi
  done
  printf .; sleep 3
done
echo
left=$(( fault + 45 - (SECONDS - started) ))
if [ "$left" -gt 0 ]; then echo "The faults begin a minute in; looking again in ${left}s…"; sleep "$left"; fi

echo
echo "What Hopwake says now:"
curl -s -H "Authorization: Bearer $TOKEN" "$API/api/fleet" | python3 -c "
import json, sys
d = json.load(sys.stdin)
devs = d['devices']
bad = [x for x in devs if x['state'] != 'ok']
print('  %d devices, %d healthy' % (len(devs), len(devs) - len(bad)))
for x in bad[:12]:
    print('  %-20s %-8s %s' % (x['device'], x['state'], x.get('stopped_at') or ''))
" || true
first=$(curl -s -H "Authorization: Bearer $TOKEN" "$API/api/fleet" | python3 -c "
import json, sys
print(next((x['device'] for x in json.load(sys.stdin)['devices'] if x['state'] not in ('ok', 'unknown')), ''))" 2>/dev/null || true)
if [ -n "$first" ]; then
  echo
  dev=$(python3 -c "import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=''))" "$first")
  curl -s -H "Authorization: Bearer $TOKEN" "$API/api/devices/$dev" | python3 -c "import json, sys; print('  ' + json.load(sys.stdin)['verdict']['sentence'])" || true
fi
cat <<EOF

Open $API and sign in as owner@hopwake.test, password hopwake-owner.
Follow one reading through every hop: docs/guides/$p.md
Stop it all: scripts/try.sh stop
EOF
exit
}
