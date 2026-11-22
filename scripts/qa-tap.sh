#!/usr/bin/env bash
# Runs the read-only tap rig (reference/qa): checks that the tap's users can
# read but not write, then measures how much one tap reads, and two taps
# splitting the load, at rising message rates.
#
#   scripts/qa-tap.sh              everything (about 12 minutes)
#   scripts/qa-tap.sh --rights     only the rights checks
#   scripts/qa-tap.sh --protobuf reference/qa/protobuf
#                                  the same with Protobuf devices, a bridge that
#                                  routes by message type, and a tap that decodes
#                                  Protobuf; the folder holds the simulator
#                                  config, broker ACL, bridge mapping, rules and
#                                  an env file (see reference/qa/protobuf)
#   scripts/qa-tap.sh --mtls       devices and tap on the mutual-TLS listener,
#                                  each with its own client certificate; also
#                                  checks that clients without one, or with one
#                                  from another CA, are turned away
#   scripts/qa-tap.sh --sinks      also a consumer group standing in for a sink,
#                                  which the tap follows by its commits with
#                                  describe rights only: adds its rate to the table
#   STEP_SECONDS=60 scripts/qa-tap.sh
#   QA_STEPS='^(10k|20k)$' scripts/qa-tap.sh   only the load steps whose names match
#   QA_KEEP=1 scripts/qa-tap.sh                keep the rig running afterwards, to look at it
#
# Prints a Markdown table at the end. The numbers depend on the machine:
# they come with its core count and load average.
set -uo pipefail
cd "$(dirname "$0")/.."
QA=(docker compose -f reference/qa/compose.yaml)
STEP=${STEP_SECONDS:-60}
WARM=${WARM_SECONDS:-20}
PROTO="" MTLS="" SINKS=""
MQ_HOP="mqtt:plant/+/+/telemetry" KF_HOP="kafka:telemetry.raw" PUB_TOPIC=plant/s1/dev-x/telemetry KAFKA_TOPIC=telemetry.raw
args=()
while [ $# -gt 0 ]; do
  case $1 in
    --protobuf) PROTO=$(cd "$2" && pwd); shift 2 ;;
    --mtls) MTLS=1; shift ;;
    --sinks) SINKS=1; shift ;;
    *) args+=("$1"); shift ;;
  esac
done
set -- "${args[@]+"${args[@]}"}"
if [ -n "$PROTO" ]; then
  # shellcheck disable=SC1091
  set -a; . "$PROTO/env"; set +a
  export QA_DIR=$PROTO QA_RULES=$PROTO/rules.yaml QA_ACL=$PROTO/acl QA_SIM=$PROTO/.sim-step.yaml
  QA_PROTOS=$(cd "$PROTO/${QA_PROTOS_DIR:-.}" && pwd); export QA_PROTOS
  cp "$PROTO/sim.yaml" "$QA_SIM"
  QA+=(-f reference/qa/compose.protobuf.yaml)
  MQ_HOP="mqtt:$QA_FILTER" KF_HOP="kafka:${QA_TOPICS%% *}" PUB_TOPIC=${QA_FILTER//+/x} KAFKA_TOPIC=${QA_TOPICS%% *}
  PUB_TOPIC=${PUB_TOPIC%/#}
fi
if [ -n "$SINKS" ]; then
  [ -z "$PROTO" ] || { echo "--sinks runs with JSON devices only" >&2; exit 2; }
  export QA_RULES=$PWD/reference/qa/rules.sinks.yaml
  QA+=(--profile sinks)
fi
if [ -n "$MTLS" ]; then
  # Devices and tap on the mutual-TLS listener, each signing in with its own
  # certificate; the tap's common name is its user, so it sends no password.
  export QA_DEVICE_BROKER=ssl://mosquitto:8884 QA_DEVICE_CA=/certs/ca.pem QA_DEVICE_CERT=/certs/devices.pem QA_DEVICE_KEY=/certs/devices.key
  export QA_TAP_MQTT=ssl://mosquitto:8884 QA_TAP_USER="" QA_TAP_PASSWORD="" QA_TAP_CERT=/certs/tap.pem QA_TAP_KEY=/certs/tap.key
fi
# simstep DEVICES INTERVAL: the Protobuf simulator's devices and their period
simstep() {
  [ -n "$PROTO" ] || return 0
  python3 - "$PROTO/sim.yaml" "$QA_SIM" "$1" "$2" <<'PY'
import re, sys
src, dst, count, every = sys.argv[1:]
s = open(src).read()
s = re.sub(r"(?m)^(  count:\s*)\d+", lambda m: m.group(1) + count, s, count=1)
s = re.sub(r"(?m)^(    every:\s*)\S+", lambda m: m.group(1) + every, s)
open(dst, "w").write(s)
PY
}

say() { printf '\n\033[1m── %s\033[0m\n' "$*"; }
stats() { docker exec hopwake-qa-sink-1 wget -qO- "localhost:4318/stats${1:-}"; }

say "Starting the rig${PROTO:+ (Protobuf: $PROTO)}"
simstep 200 2s
DEVICES=200 INTERVAL=2s "${QA[@]}" up -d --build --wait mosquitto kafka sink >/dev/null 2>&1 || "${QA[@]}" up -d --build
DEVICES=200 INTERVAL=2s "${QA[@]}" up -d --build >/dev/null 2>&1

say "What the tap's users may do"
mqtt=$(docker exec hopwake-qa-mosquitto-1 mosquitto_pub -h mosquitto -p 8883 --cafile /certs/ca.pem \
  -u hopwake-tap -P qa-tap-password -V 5 -q 1 -t "$PUB_TOPIC" -m '{}' -d 2>&1 | grep -o 'RC:[0-9]*')
[ "$mqtt" = "RC:135" ] && echo "  MQTT: publishing as hopwake-tap is refused (PUBACK reason 135, not authorized)" \
                       || echo "  MQTT: UNEXPECTED, publish answered $mqtt"
if [ -n "$MTLS" ]; then
  # pub ARGS...: what a QoS 1 publish on the mutual-TLS listener gets back
  pub() { docker exec hopwake-qa-mosquitto-1 timeout 10 mosquitto_pub -h mosquitto -p 8884 -V 5 -q 1 -t "$PUB_TOPIC" -m '{}' -d "$@" 2>&1 |
          grep -oE 'RC:[0-9]+|Connection error|Error: [A-Za-z ]+|Problem setting TLS options|handshake failure|certificate unknown|unknown ca' | head -1; }
  r=$(pub --cafile /certs/ca.pem --cert /certs/tap.pem --key /certs/tap.key)
  [ "$r" = "RC:135" ] && echo "  mTLS: the tap's certificate signs in, but publishing with it is refused (reason 135)" \
                      || echo "  mTLS: UNEXPECTED, publishing with the tap's certificate answered ${r:-nothing}"
  r=$(pub --cafile /certs/ca.pem --cert /certs/devices.pem --key /certs/devices.key)
  [ "$r" = "RC:0" ] && echo "  mTLS: the devices' certificate may publish" \
                    || echo "  mTLS: UNEXPECTED, publishing with the devices' certificate answered ${r:-nothing}"
  r=$(pub --cafile /certs/ca.pem)
  case $r in RC:*) echo "  mTLS: UNEXPECTED, a client without a certificate got $r" ;;
             *) echo "  mTLS: a client without a certificate is turned away (${r:-no connection})" ;; esac
  r=$(pub --cafile /certs/ca.pem --cert /certs/rogue.pem --key /certs/rogue.key)
  case $r in RC:*) echo "  mTLS: UNEXPECTED, hopwake-tap signed by another CA got $r" ;;
             *) echo "  mTLS: hopwake-tap signed by another CA is turned away (${r:-no connection})" ;; esac
fi
kafka=$(docker exec hopwake-qa-kafka-1 sh -c '
  printf "security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-512\nsasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"hopwake-tap\" password=\"qa-tap-password\";\n" > /tmp/tap.properties
  echo x | timeout 40 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29093 --producer.config /tmp/tap.properties --topic '"$KAFKA_TOPIC"' 2>&1 | grep -oE "[A-Za-z]+AuthorizationException" | head -1
  timeout 40 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29093 --consumer.config /tmp/tap.properties --topic '"$KAFKA_TOPIC"' --group someone-else --max-messages 1 2>&1 | grep -oE "[A-Za-z]+AuthorizationException" | head -1')
echo "$kafka" | sed -n 1p | sed 's/^/  Kafka: producing as hopwake-tap is refused: /'
echo "$kafka" | sed -n 2p | sed 's/^/  Kafka: joining another consumer group is refused: /'
docker logs hopwake-qa-tap-1 2>&1 | grep -E "without a consumer group|mqtt: watching" | tail -2 | sed 's/^[0-9/: ]*/  tap: /'
[ "${1:-}" = "--rights" ] && exit 0

rows=()
# step NAME DEVICES INTERVAL SAMPLE TAPS
step() {
  local name=$1 devices=$2 interval=$3 sample=$4 taps=$5
  [[ $name =~ ${QA_STEPS:-.} ]] || return 0
  say "$name: $devices devices every $interval, sample 1 in $sample, $taps tap(s)"
  local share="" group=none profile=()
  if [ "$taps" = 2 ]; then share=hopwake; group=hopwake-tap; profile=(--profile two-taps); fi
  simstep "$devices" "$interval"
  DEVICES=$devices INTERVAL=$interval TAP_SAMPLE=$sample TAP_MQTT_SHARE=$share TAP_GROUP=$group \
    "${QA[@]}" "${profile[@]}" up -d --force-recreate devices tap $( [ "$taps" = 2 ] && echo tap-b ) >/dev/null 2>&1
  [ "$taps" = 1 ] && docker rm -f hopwake-qa-tap-b-1 >/dev/null 2>&1
  sleep "$WARM"
  local a b
  a=$(stats '?reset_delay=1'); local t0=$(date +%s)
  local cpu=0 mem=0 n=0
  while [ $(( $(date +%s) - t0 )) -lt "$STEP" ]; do
    for c in hopwake-qa-tap-1 $( [ "$taps" = 2 ] && echo hopwake-qa-tap-b-1 ); do
      read -r c1 m1 < <(docker stats --no-stream --format '{{.CPUPerc}} {{.MemUsage}}' "$c" | sed 's/%//; s/MiB.*//; s/GiB.*/000/')
      cpu=$(echo "$cpu + ${c1:-0}" | bc); mem=$(echo "if (${m1:-0} > $mem) ${m1:-0} else $mem" | bc)
    done
    n=$((n + 1)); sleep 5
  done
  b=$(stats); local secs=$(( $(date +%s) - t0 ))
  local load; load=$(sysctl -n vm.loadavg | awk '{print $2}')
  MQ_HOP=$MQ_HOP KF_HOP=$KF_HOP SINKS=$SINKS python3 - "$a" "$b" "$secs" "$name" "$devices" "$interval" "$sample" "$taps" "$cpu" "$n" "$mem" "$load" <<'PY'
import json, os, sys
a, b = json.loads(sys.argv[1]), json.loads(sys.argv[2])
secs, name, devices, interval, sample, taps = float(sys.argv[3]), *sys.argv[4:9]
cpu, n, mem, load = float(sys.argv[9]), int(sys.argv[10]), float(sys.argv[11]), sys.argv[12]
iv = float(interval.rstrip("s"))
d = lambda m, k: (b.get(m, {}).get(k, 0) - a.get(m, {}).get(k, 0)) / secs
mq, kf = os.environ["MQ_HOP"], os.environ["KF_HOP"]
spans = (b["spans"] - a["spans"]) / secs
group = f" {d('tap_seen', 'group:qa-sink'):,.0f} | {d('tap_missed', 'group:qa-sink'):,.0f} |" if os.environ["SINKS"] else ""
row = f"| {name} | {int(devices)/iv:,.0f} | {d('tap_seen', mq):,.0f} | {d('tap_missed', mq):,.0f} | {d('tap_seen', kf):,.0f} |{group} {b['tap_max_delay_ms'].get(kf, 0):,} / {b['tap_max_delay_ms'].get(mq, 0):,} | {spans:,.0f} | {cpu / max(n, 1):.0f}% | {mem:.0f} MiB | {load} |"
print(row)
open("/tmp/hopwake-qa-rows", "a").write(row + "\n")
PY
}

rm -f /tmp/hopwake-qa-rows
step "1k" 2000 2s 1 1
step "5k" 10000 2s 1 1
step "10k" 20000 2s 1 1
step "20k" 40000 2s 1 1
step "20k sampled" 40000 2s 10 1
step "20k, two taps" 40000 2s 1 2

say "Results"
echo "Cores: $(sysctl -n hw.ncpu). Every step ran ${STEP}s after ${WARM}s of warm-up.${PROTO:+ Protobuf from $PROTO.}${MTLS:+ Devices and tap over mutual TLS.}"
echo
if [ -n "$SINKS" ]; then
  echo "| Step | Offered msg/s | MQTT read/s | MQTT missed/s | Kafka read/s | Group hop/s | Group missed/s | Max delay ms, Kafka / MQTT | Hop events out/s | Tap CPU (all taps) | Tap memory (largest) | Load avg (5 min) |"
  echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
else
  echo "| Step | Offered msg/s | MQTT read/s | MQTT missed/s | Kafka read/s | Max delay ms, Kafka / MQTT | Hop events out/s | Tap CPU (all taps) | Tap memory (largest) | Load avg (5 min) |"
  echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
fi
cat /tmp/hopwake-qa-rows

# The rig stays up only when asked (QA_KEEP=1), to look at it afterwards.
if [ -z "${QA_KEEP:-}" ]; then
  "${QA[@]}" --profile '*' down -v >/dev/null 2>&1
fi
