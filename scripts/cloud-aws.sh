#!/usr/bin/env bash
# Runs the AWS IoT Core pipeline (reference/aws) against real AWS, once:
#
#   scripts/cloud-aws.sh up     creates the stream, the rule, the roles and the certificates
#   scripts/cloud-aws.sh run    runs devices, function and Hopwake locally against them, then the shared checks
#   scripts/cloud-aws.sh down   deletes everything up created, and lists anything left with the tag
#
# What it creates, in AWS_REGION (default eu-central-1), every taggable piece
# tagged app=hopwake (HOPWAKE_TAG changes the value):
#   - Kinesis stream hopwake-telemetry, 2 provisioned shards
#   - IoT Core rule hopwake_telemetry: SELECT *, topic(3) AS thing FROM
#     'plant/+/+/telemetry', into the stream keyed by the device
#   - IAM role hopwake-iot-rule, which the rule uses to write the stream
#   - IAM role hopwake-read, read-only on the stream, for the tap and the function
#   - two IoT certificates and policies: the devices' (connect, publish) and
#     the tap's (connect, subscribe, receive: read-only)
#
# Faults, FAULT_AFTER (default 120 s) after run starts: the script narrows the
# rule so dev-00003's readings no longer reach the stream, and the function
# drops dev-00004's. Costs cents: a run is about 15 minutes, 10 devices every 2 s.
# Certificates, keys and ids live in HOPWAKE_CLOUD_DIR (default $TMPDIR/hopwake-aws).
set -euo pipefail
cd "$(dirname "$0")/.."
export AWS_REGION=${AWS_REGION:-eu-central-1} AWS_PAGER=""
TAG=${HOPWAKE_TAG:-hopwake}
STREAM=hopwake-telemetry RULE=hopwake_telemetry RULE_ROLE=hopwake-iot-rule READ_ROLE=hopwake-read
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-aws}
FAULT_AFTER=${FAULT_AFTER:-120s}
SQL="SELECT *, topic(3) AS thing FROM 'plant/+/+/telemetry'"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
STREAM_ARN="arn:aws:kinesis:$AWS_REGION:$ACCOUNT:stream/$STREAM"

policy() { if [ "$1" = device ]; then echo hopwake-devices; else echo hopwake-tap; fi; }

rule_payload() { # rule_payload SQL
  python3 -c 'import json,sys; print(json.dumps({"sql": sys.argv[1], "awsIotSqlVersion": "2016-03-23", "ruleDisabled": False,
    "actions": [{"kinesis": {"roleArn": sys.argv[2], "streamName": sys.argv[3], "partitionKey": "${topic(3)}"}}]}))' \
    "$1" "arn:aws:iam::$ACCOUNT:role/$RULE_ROLE" "$STREAM"
}

up() {
  mkdir -p "$STATE"; chmod 700 "$STATE"
  echo "stream $STREAM"
  aws kinesis create-stream --stream-name "$STREAM" --shard-count 2
  aws kinesis wait stream-exists --stream-name "$STREAM"
  aws kinesis add-tags-to-stream --stream-name "$STREAM" --tags "app=$TAG"

  echo "roles $RULE_ROLE, $READ_ROLE"
  aws iam create-role --role-name "$RULE_ROLE" --tags "Key=app,Value=$TAG" --query Role.Arn --output text \
    --assume-role-policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"iot.amazonaws.com\"},\"Action\":\"sts:AssumeRole\",\"Condition\":{\"StringEquals\":{\"aws:SourceAccount\":\"$ACCOUNT\"}}}]}"
  aws iam put-role-policy --role-name "$RULE_ROLE" --policy-name write-stream \
    --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"kinesis:PutRecord\",\"Resource\":\"$STREAM_ARN\"}]}"
  aws iam create-role --role-name "$READ_ROLE" --tags "Key=app,Value=$TAG" --query Role.Arn --output text \
    --assume-role-policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"AWS\":\"arn:aws:iam::$ACCOUNT:root\"},\"Action\":\"sts:AssumeRole\"}]}"
  aws iam put-role-policy --role-name "$READ_ROLE" --policy-name read-stream \
    --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"kinesis:DescribeStream\",\"kinesis:DescribeStreamSummary\",\"kinesis:ListShards\",\"kinesis:GetShardIterator\",\"kinesis:GetRecords\"],\"Resource\":\"$STREAM_ARN\"}]}"

  echo "certificates and policies"
  local p="arn:aws:iot:$AWS_REGION:$ACCOUNT"
  aws iot create-policy --policy-name hopwake-devices --tags "Key=app,Value=$TAG" --query policyArn --output text --policy-document \
    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"iot:Connect\",\"Resource\":\"$p:client/hopwake-dev-*\"},{\"Effect\":\"Allow\",\"Action\":\"iot:Publish\",\"Resource\":\"$p:topic/plant/*\"}]}"
  aws iot create-policy --policy-name hopwake-tap --tags "Key=app,Value=$TAG" --query policyArn --output text --policy-document \
    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"iot:Connect\",\"Resource\":\"$p:client/hopwake-tap-*\"},{\"Effect\":\"Allow\",\"Action\":\"iot:Subscribe\",\"Resource\":\"$p:topicfilter/plant/*\"},{\"Effect\":\"Allow\",\"Action\":\"iot:Receive\",\"Resource\":\"$p:topic/plant/*\"}]}"
  local who arn
  for who in device tap; do
    arn=$(aws iot create-keys-and-certificate --set-as-active --certificate-pem-outfile "$STATE/$who.pem" \
      --private-key-outfile "$STATE/$who.key" --query certificateArn --output text)
    echo "$arn" > "$STATE/$who.arn"
    aws iot attach-policy --policy-name "$(policy $who)" --target "$arn"
  done
  chmod 600 "$STATE"/*.key

  echo "rule $RULE"
  local i
  for i in $(seq 1 12); do # a new role takes some seconds before IoT may pass it
    aws iot create-topic-rule --rule-name "$RULE" --tags "app=$TAG" --topic-rule-payload "$(rule_payload "$SQL")" 2>"$STATE/rule.err" && break
    sleep 5
  done
  aws iot get-topic-rule --rule-name "$RULE" --query rule.sql --output text
  aws iot describe-endpoint --endpoint-type iot:Data-ATS --query endpointAddress --output text > "$STATE/endpoint"
  echo "endpoint $(cat "$STATE/endpoint")"
}

run() {
  local endpoint; endpoint=$(cat "$STATE/endpoint")
  eval "$(aws sts assume-role --role-arn "arn:aws:iam::$ACCOUNT:role/$READ_ROLE" --role-session-name hopwake-run \
    --query 'Credentials.[AccessKeyId,SecretAccessKey,SessionToken]' --output text |
    awk '{print "export READ_ACCESS_KEY_ID="$1" READ_SECRET_ACCESS_KEY="$2" READ_SESSION_TOKEN="$3}')"
  export IOT_ENDPOINT=$endpoint HOPWAKE_CERTS=$STATE FAULT_AFTER
  docker compose -f reference/aws/cloud.compose.yaml up -d --build
  local started=$SECONDS
  HOPWAKE_RULES=../reference/aws/cloud-rules.yaml HOPWAKE_FLEET=../reference/aws/fleet.txt \
    HOPWAKE_NETWORK=hopwake-aws-cloud_default HOPWAKE_CERTS=$STATE \
    TAP_MQTT="mqtts://$endpoint:8883" TAP_MQTT_CERT=/etc/hopwake/certs/tap.pem TAP_MQTT_KEY=/etc/hopwake/certs/tap.key \
    TAP_MQTT_CLIENT_ID=hopwake-tap-1 TAP_KINESIS_REGION=$AWS_REGION \
    AWS_ACCESS_KEY_ID=$READ_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY=$READ_SECRET_ACCESS_KEY AWS_SESSION_TOKEN=$READ_SESSION_TOKEN \
    docker compose -f deploy/compose.yaml up -d --build
  local fault=${FAULT_AFTER%s}
  sleep $(( fault - (SECONDS - started) > 0 ? fault - (SECONDS - started) : 0 ))
  echo "fault: the rule no longer passes on dev-00003"
  aws iot replace-topic-rule --rule-name "$RULE" --topic-rule-payload "$(rule_payload "$SQL WHERE topic(3) <> 'dev-00003'")"
  sleep 90
  CHECK_WAIT=${CHECK_WAIT:-240} scripts/check-scenario.sh reference/aws/cloud-checks.env
}

down() {
  docker compose -f deploy/compose.yaml down 2>/dev/null || true
  IOT_ENDPOINT=x HOPWAKE_CERTS=. READ_ACCESS_KEY_ID=x READ_SECRET_ACCESS_KEY=x READ_SESSION_TOKEN=x \
    docker compose -f reference/aws/cloud.compose.yaml down 2>/dev/null || true
  aws iot delete-topic-rule --rule-name "$RULE" 2>/dev/null || true
  local who arn
  for who in device tap; do
    [ -f "$STATE/$who.arn" ] || continue
    arn=$(cat "$STATE/$who.arn")
    aws iot detach-policy --policy-name "$(policy $who)" --target "$arn" 2>/dev/null || true
    aws iot update-certificate --certificate-id "${arn##*/}" --new-status INACTIVE 2>/dev/null || true
    aws iot delete-certificate --certificate-id "${arn##*/}" 2>/dev/null || true
  done
  aws iot delete-policy --policy-name hopwake-devices 2>/dev/null || true
  aws iot delete-policy --policy-name hopwake-tap 2>/dev/null || true
  aws iam delete-role-policy --role-name "$RULE_ROLE" --policy-name write-stream 2>/dev/null || true
  aws iam delete-role --role-name "$RULE_ROLE" 2>/dev/null || true
  aws iam delete-role-policy --role-name "$READ_ROLE" --policy-name read-stream 2>/dev/null || true
  aws iam delete-role --role-name "$READ_ROLE" 2>/dev/null || true
  aws kinesis delete-stream --stream-name "$STREAM" --enforce-consumer-deletion 2>/dev/null || true
  aws kinesis wait stream-not-exists --stream-name "$STREAM" 2>/dev/null || true
  rm -rf "$STATE"
  echo "left with app=$TAG in $AWS_REGION (the tag index can lag some minutes):"
  aws resourcegroupstaggingapi get-resources --tag-filters "Key=app,Values=$TAG" --query 'ResourceTagMappingList[].ResourceARN' --output text
  aws iam list-roles --query "Roles[?starts_with(RoleName,'hopwake-')].RoleName" --output text
}

case ${1:-} in
  up) up ;;
  run) run ;;
  down) down ;;
  *) echo "usage: $0 up|run|down"; exit 2 ;;
esac
