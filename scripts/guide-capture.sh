#!/usr/bin/env bash
# Refreshes a scenario guide's captured values and screenshots from a real run
# (docs/guides/<scenario>.md, data/<scenario>.json, img/). It starts the
# scenario and Hopwake, waits for the planted faults and their alerts,
# captures, takes the screenshots, renders the guide and stops everything.
#
#   scripts/guide-capture.sh mqtt-kafka
#   KEEP=1 scripts/guide-capture.sh mqtt-kafka   leave it running after
#
# Needs Docker, Go and uv (for the screenshots; set CHROME to a Chromium
# binary if Playwright's own is not installed). Takes about 12 minutes.
set -euo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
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
past_faults() { # past_faults <seconds>: the planted faults start a fixed time after the pipeline; a
  # state checked before then can be a pipeline still starting, not the fault
  local left=$(( $1 - (SECONDS - started) ))
  [ "$left" -le 0 ] || { echo "letting the planted faults begin (${left}s)…"; sleep "$left"; }
}
wait_for() { # message, then a command that succeeds when ready; up to 15 minutes
  local what=$1; shift
  echo "waiting for $what…"
  for _ in $(seq 1 180); do "$@" && return 0; sleep 5; done
  echo "gave up waiting for $what" >&2; exit 1
}

case $scenario in
  mqtt-kafka)
    compose=reference/mqtt-kafka/compose.yaml
    BRIDGE_FAULT_DROP_DEVICES=SN00000042 SERIES_FAULT_SKIP_ASSETS=100046 FAULT_AFTER=150s \
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/mqtt-kafka/rules.yaml HOPWAKE_PROTOS=../reference/mqtt-kafka/protos \
    HOPWAKE_PROFILES=../reference/mqtt-kafka/profiles HOPWAKE_FLEET=../reference/mqtt-kafka/fleet.txt \
    HOPWAKE_NETWORK=hopwake-mqtt-kafka_default \
      docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=SN00000030 stopped=SN00000043
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/SN00000032/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state SN00000042)\" = stopped ] && [ \"\$(\"$0\" --state SN00000046)\" = stopped ]"
    # The faults' alerts come 2 minutes after each stop (rules.yaml); wait
    # for them, not for a fixed time, so a slow start cannot outrun them.
    wait_for "the planted faults' alerts" sh -c "\"$0\" --received | grep -q SN00000042 && \"$0\" --received | grep -q SN00000046"
    sleep 30 # the rest of the alerts sent in the same round
    "$0" --received >/tmp/guide-alerts.json
    note="the MQTT and Kafka scenario on one machine"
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
    started=$SECONDS
    device=dev-00001 stopped=dev-00042
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    for d in dev-00002 dev-00044 dev-00045; do
      curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
        -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/$d/watch"
    done
    # Someone asks the API for the watched device's readings, so they are served.
    (while true; do curl -s -o /dev/null "http://localhost:8080/api/devices/$device/readings?limit=5"; sleep 2; done) &
    asker=$!
    past_faults 170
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
    started=$SECONDS
    device=dev-01 stopped=dev-04
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 170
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
    started=$SECONDS
    wait_for "the tap" sh -c "docker logs hopwake-tap-1 2>&1 | grep -q 'mqtt: watching'"
    docker compose -f "$compose" up -d --build
    device=plant/edge-1/pump-1 stopped=plant/edge-3/pump-1
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/plant%2Fedge-1%2Fpump-2/watch"
    # Both faults, not a stop seen while the host was still starting.
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state plant/edge-3/pump-1)\" = stopped ] && [ \"\$(\"$0\" --state plant/edge-2/pump-3)\" = stopped ]"
    sleep 30
    note="the Sparkplug B scenario on one machine"
    alerts="" also=plant/edge-2/pump-3 precision=1ms
    # A tap that missed the births names metrics alias:N; such a capture
    # would show the wrong thing.
    verify='! grep -q "alias:[0-9]" docs/guides/data/sparkplug.json' 
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  lorawan)
    compose=reference/lorawan/compose.yaml
    # Ten sensors, three gateways, ChirpStack. 120 s in: the application
    # drops sensor-05's readings, sensor-07 signs its frames with a key the
    # network server does not have, and sensor-09 falls silent.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/lorawan/rules.yaml HOPWAKE_FLEET=../reference/lorawan/fleet.txt \
    HOPWAKE_NETWORK=hopwake-lorawan_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=70b3d57ed0000001 stopped=70b3d57ed0000007
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/70b3d57ed0000002/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state 70b3d57ed0000005)\" = stopped ] && [ \"\$(\"$0\" --state 70b3d57ed0000007)\" = stopped ] && [ \"\$(\"$0\" --state 70b3d57ed0000009)\" = silent ]"
    sleep 30
    note="the LoRaWAN scenario on one machine"
    alerts="" also=70b3d57ed0000005,70b3d57ed0000009 precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  edge)
    compose=reference/edge/compose.yaml
    # Three gateways, four sensors each. 120 s in, gw-2's uplink goes down for
    # three minutes, and the broker starts refusing gw-3's readings; each
    # gateway keeps up to 100 readings and drops the oldest past that.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/edge/rules.yaml HOPWAKE_FLEET=../reference/edge/fleet.txt \
    HOPWAKE_NETWORK=hopwake-edge_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=sensor-01 stopped=sensor-09
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/sensor-02/watch"
    # gw-2 is back 300 s in and sends what it kept.
    past_faults 330
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state sensor-09)\" = held ] && [ \"\$(\"$0\" --state sensor-05)\" = ok ]"
    sleep 30
    note="the edge store-and-forward scenario on one machine"
    alerts="" also=sensor-05 precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  sinks)
    compose=reference/sinks/compose.yaml
    # Kafka Connect's JDBC and S3 sinks and a Flink job read one topic. 120 s
    # in, dev-07 leaves out a field its schema requires; the Connect sinks
    # send its readings to their dead-letter topics.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/sinks/rules.yaml HOPWAKE_FLEET=../reference/sinks/fleet.txt \
    HOPWAKE_VERIFY_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse \
    HOPWAKE_NETWORK=hopwake-sinks_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-07
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    past_faults 170
    wait_for "the planted fault" sh -c "[ \"\$(\"$0\" --state dev-07)\" = stopped ]"
    sleep 30
    note="the sinks scenario on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  rabbitmq)
    compose=reference/rabbitmq/compose.yaml
    # 120 s in, the ingest worker drops dev-03, and dev-04 reports 200 °C,
    # which the store refuses with a reason.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/rabbitmq/rules.yaml HOPWAKE_FLEET=../reference/rabbitmq/fleet.txt \
    TAP_RABBITMQ=amqp://hopwake-tap:hopwake-tap@rabbitmq:5672/ \
    HOPWAKE_NETWORK=hopwake-rabbitmq_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-03
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-03)\" = stopped ] && [ \"\$(\"$0\" --state dev-04)\" = stopped ]"
    sleep 30
    note="the RabbitMQ scenario on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  nats)
    compose=reference/nats/compose.yaml
    # 120 s in, dev-05 moves to site s4, which the stream does not take, and
    # dev-07 reports a humidity of 140 %, which the store refuses with a reason.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/nats/rules.yaml HOPWAKE_FLEET=../reference/nats/fleet.txt \
    TAP_NATS=nats://hopwake-tap:hopwake-tap@nats:4222 \
    HOPWAKE_NETWORK=hopwake-nats_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-05
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-05)\" = stopped ] && [ \"\$(\"$0\" --state dev-07)\" = stopped ]"
    sleep 30
    note="the NATS scenario on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  pubsub)
    compose=reference/pubsub/compose.yaml
    # On Google's emulator; with GCP_PROJECT, on that real project instead,
    # with the credentials scripts/cloud-gcp.sh up made (scripts/cloud-gcp.sh capture).
    pipeline_env=() tap_env=(TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085)
    note="the Pub/Sub scenario on Google's Pub/Sub emulator, on one machine"
    if [ -n "${GCP_PROJECT:-}" ]; then
      gst=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-gcp}
      [ -f "$gst/tap.json" ] || { echo "run scripts/cloud-gcp.sh up first" >&2; exit 1; }
      pipeline_env=(PUBSUB_EMULATOR_HOST= PUBSUB_PROJECT="$GCP_PROJECT" GCP_CREDENTIALS="$gst/pipeline.json")
      tap_env=(TAP_PUBSUB_PROJECT="$GCP_PROJECT" PUBSUB_EMULATOR_HOST= HOPWAKE_GCP_CREDENTIALS="$gst/tap.json")
      note="the Pub/Sub scenario on a real Google Cloud project; the devices, workers and Hopwake on one machine"
    fi
    # 120 s in, dev-06 becomes a model the ingest subscription's filter leaves
    # out, and dev-08 reports a humidity of 140 %, which Pub/Sub dead-letters.
    env ${pipeline_env[@]+"${pipeline_env[@]}"} HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    if [ -n "${GCP_PROJECT:-}" ]; then
      # Pub/Sub moves dead letters as its own service agent.
      agent=serviceAccount:service-$(gcloud projects describe "$GCP_PROJECT" --format 'value(projectNumber)')@gcp-sa-pubsub.iam.gserviceaccount.com
      wait_for "the topics" gcloud --project "$GCP_PROJECT" pubsub subscriptions describe readings-store --format 'value(name)'
      gcloud --project "$GCP_PROJECT" --quiet pubsub topics add-iam-policy-binding readings-dead --member "$agent" --role roles/pubsub.publisher >/dev/null
      gcloud --project "$GCP_PROJECT" --quiet pubsub subscriptions add-iam-policy-binding readings-store --member "$agent" --role roles/pubsub.subscriber >/dev/null
    fi
    env "${tap_env[@]}" HOPWAKE_RULES=../reference/pubsub/rules.yaml HOPWAKE_FLEET=../reference/pubsub/fleet.txt \
    HOPWAKE_NETWORK=hopwake-pubsub_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-06
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-06)\" = stopped ] && [ \"\$(\"$0\" --state dev-08)\" = stopped ]"
    sleep 30
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  dataflow)
    compose=reference/dataflow/compose.yaml
    # 120 s in, dev-03 moves to a site the job does not know, and dev-07 sends
    # its humidity as text, which BigQuery refuses.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/dataflow/rules.yaml HOPWAKE_FLEET=../reference/dataflow/fleet.txt \
    TAP_PUBSUB_PROJECT=hopwake-local PUBSUB_EMULATOR_HOST=pubsub:8085 \
    HOPWAKE_STORE_BIGQUERY='project=hopwake-local;endpoint=http://bigquery:9050' \
    HOPWAKE_NETWORK=hopwake-dataflow_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-03
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 200
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-03)\" = stopped ] && [ \"\$(\"$0\" --state dev-07)\" = stopped ]"
    sleep 30
    note="the Dataflow scenario on Google's Pub/Sub emulator and a BigQuery emulator, the job on Beam's direct runner, on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  http-coap)
    compose=reference/http-coap/compose.yaml
    # 120 s in, dev-03 sends last year's token (401) and dev-08's CoAP
    # payloads grow over the limit (4.13); the ingest service refuses both.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/http-coap/rules.yaml HOPWAKE_FLEET=../reference/http-coap/fleet.txt \
    HOPWAKE_NETWORK=hopwake-http-coap_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-03
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-03)\" = stopped ] && [ \"\$(\"$0\" --state dev-08)\" = stopped ]"
    sleep 30
    note="the HTTP and CoAP scenario on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  plants)
    compose=reference/plants/compose.yaml
    # 120 s in, plant P-07's link is cut, and three sensors of P-03 go quiet.
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/plants/rules.yaml HOPWAKE_FLEET=../reference/plants/fleet.txt \
    HOPWAKE_NETWORK=hopwake-plants_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-0001 stopped=dev-0241
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-0002/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-0241)\" = silent ] && [ \"\$(\"$0\" --state dev-0081)\" = silent ]"
    export RECEIVED_NET=hopwake-plants_default
    wait_for "the plant's alert" sh -c "\"$0\" --received | grep -q 'plant:P-07'"
    sleep 30
    "$0" --received >/tmp/guide-alerts.json
    note="the plants scenario on one machine"
    alerts=/tmp/guide-alerts.json also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  stores)
    compose=reference/stores/compose.yaml
    # EXPLORER_URL: the emulator on another (x86-64) machine, instead of here.
    [ -n "${EXPLORER_URL:-}" ] && export EXPLORER_HERE=0
    # 120 s in, Data Explorer's ingestion leaves dev-05 out, the warehouse's dev-06.
    ACCEPT_EULA=Y HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
      docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/stores/rules.yaml HOPWAKE_FLEET=../reference/stores/fleet.txt \
    HOPWAKE_STORE_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse \
    HOPWAKE_STORE_ADX="Data Source=${EXPLORER_URL:-http://explorer:8080}" \
    HOPWAKE_NETWORK=hopwake-stores_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=dev-01 stopped=dev-05
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/dev-02/watch"
    past_faults 200
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state dev-05)\" = stopped ] && [ \"\$(\"$0\" --state dev-06)\" = stopped ]"
    sleep 30
    note="the stores scenario on one machine, Data Explorer on Microsoft's emulator"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; ACCEPT_EULA=Y docker compose -f "$compose" down -v; } ;;
  opcua)
    compose=reference/opcua/compose.yaml
    # 120 s in, plc-2/SlowUInt3 falls out of the gateway, and plc-1/SlowUInt5 is forwarded as text.
    FAULT_AFTER=120s docker compose -f "$compose" up -d --build
    HOPWAKE_RULES=../reference/opcua/rules.yaml HOPWAKE_FLEET=../reference/opcua/fleet.txt HOPWAKE_OPCUA_PASSWORD=hopwake-tap \
    HOPWAKE_NETWORK=hopwake-opcua_default docker compose -f deploy/compose.yaml up -d --build
    started=$SECONDS
    device=plc-1/SlowUInt1 stopped=plc-2/SlowUInt3
    wait_for "Hopwake" curl -sf -o /dev/null -H "Authorization: Bearer $token" "$api/api/fleet"
    curl -s -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d '{"minutes":120,"note":"guide capture"}' "$api/api/devices/plc-1%2FSlowUInt2/watch"
    past_faults 170
    wait_for "the planted faults" sh -c "[ \"\$(\"$0\" --state plc-2/SlowUInt3)\" = stopped ] && [ \"\$(\"$0\" --state plc-1/SlowUInt5)\" = stopped ]"
    sleep 30
    note="the OPC UA scenario on one machine"
    alerts="" also="" precision=0s
    stop() { docker compose -f deploy/compose.yaml down -v; docker compose -f "$compose" down -v; } ;;
  --state) fleet_state "$2"; exit 0 ;;
  --received) docker run --rm --network "${RECEIVED_NET:-hopwake-mqtt-kafka_default}" curlimages/curl:8.11.1 -s webhook-sink:8099/received; exit 0 ;;
  *) echo "no capture recipe for $scenario yet" >&2; exit 2 ;;
esac

go run ./cmd/guidedoc capture -scenario "$scenario" -device "$device" ${alerts:+-alerts "$alerts"} ${also:+-also "$also"} -precision "$precision" -note "$note"
if [ -n "${verify:-}" ] && ! sh -c "$verify"; then
  echo "the capture fails its check ($verify); run it again" >&2
  exit 1
fi
uv run --quiet scripts/guide-screens.py "$scenario" device="$device" stopped="$stopped"
go run ./cmd/guidedoc render -scenario "$scenario"
[ -n "${KEEP:-}" ] || stop
echo "done: review git diff docs/guides"
exit
}
exit
}
