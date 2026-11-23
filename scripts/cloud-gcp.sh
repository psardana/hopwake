#!/usr/bin/env bash
# Runs the Pub/Sub pipeline (reference/pubsub) against real Google Cloud
# Pub/Sub, once:
#
#   scripts/cloud-gcp.sh up     makes the tap's service account and its role
#   scripts/cloud-gcp.sh run    runs devices, workers and Hopwake locally against the project, then the shared checks
#   scripts/cloud-gcp.sh capture  captures the Pub/Sub guide's values and screenshots from a run on the project
#   scripts/cloud-gcp.sh down   deletes everything up and run made, and lists anything left with the label
#
# Needs: the gcloud CLI, signed in (gcloud auth login) with application default
# credentials (gcloud auth application-default login), and GCP_PROJECT, a
# project with billing on that you may change.
#
# What it makes in GCP_PROJECT, every labelled piece labelled app=hopwake:
#   - the Pub/Sub API, turned on
#   - service account hopwake-tap, and a custom role hopwakeTap holding only
#     pubsub.subscriptions.create, .get, .consume and pubsub.topics.attachSubscription
#   - run: topics telemetry, readings, readings-dead and the pipeline's three
#     subscriptions (made by the scenario's setup, as your account), and the
#     tap's own subscriptions hopwake-tap.<topic> (made by the tap, as hopwake-tap);
#     Pub/Sub's own service agent may publish to readings-dead and read
#     readings-store, which dead-lettering needs
#
# The tap signs in as hopwake-tap by impersonation, with no key: your account
# is given roles/iam.serviceAccountTokenCreator on that one service account.
# Costs nothing in practice: a run is about 15 minutes, 10 devices every 2 s,
# about 40 MB of Pub/Sub throughput, inside the free 10 GiB a month.
# State lives in HOPWAKE_CLOUD_DIR (default $TMPDIR/hopwake-gcp).
set -euo pipefail
cd "$(dirname "$0")/.."
P=${GCP_PROJECT:?set GCP_PROJECT to the project to run in}
SA=hopwake-tap@$P.iam.gserviceaccount.com
ROLE=hopwakeTap
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-gcp}
ADC=${CLOUDSDK_CONFIG:-$HOME/.config/gcloud}/application_default_credentials.json
ME=$(gcloud config get-value account 2>/dev/null)
g() { gcloud --project "$P" --quiet "$@"; }

up() {
  mkdir -p "$STATE"; chmod 700 "$STATE"
  [ -f "$ADC" ] || { echo "no application default credentials: run gcloud auth application-default login" >&2; exit 1; }
  echo "Pub/Sub and IAM credentials APIs"
  g services enable pubsub.googleapis.com iamcredentials.googleapis.com
  echo "role $ROLE"
  # A role deleted less than 7 days ago cannot be made again, only undeleted.
  if ! g iam roles describe "$ROLE" >/dev/null 2>&1 || [ "$(g iam roles describe "$ROLE" --format 'value(deleted)')" = True ]; then
    g iam roles undelete "$ROLE" >/dev/null 2>&1 || g iam roles create "$ROLE" --title "Hopwake tap" \
      --description "Read Pub/Sub topics through subscriptions of its own" \
      --permissions pubsub.subscriptions.create,pubsub.subscriptions.get,pubsub.subscriptions.consume,pubsub.topics.attachSubscription
  fi
  echo "service account $SA"
  g iam service-accounts describe "$SA" >/dev/null 2>&1 || g iam service-accounts create hopwake-tap --display-name "Hopwake tap"
  # A service account just made takes a few seconds to be known to IAM.
  for i in 1 2 3 4 5 6; do
    g projects add-iam-policy-binding "$P" --member "serviceAccount:$SA" --role "projects/$P/roles/$ROLE" --condition None >/dev/null 2>&1 && break
    [ "$i" = 6 ] && { echo "could not grant $ROLE to $SA" >&2; exit 1; }
    sleep 10
  done
  g iam service-accounts add-iam-policy-binding "$SA" --member "user:$ME" --role roles/iam.serviceAccountTokenCreator >/dev/null
  # The tap's credentials: your own, used to act as hopwake-tap.
  python3 - "$ADC" "$SA" "$STATE/tap.json" <<'PY'
import json, sys
src, sa, out = sys.argv[1:]
cred = {"type": "impersonated_service_account",
        "service_account_impersonation_url": f"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{sa}:generateAccessToken",
        "source_credentials": json.load(open(src)), "delegates": []}
with open(out, "w") as f:
    json.dump(cred, f)
PY
  chmod 600 "$STATE/tap.json"
  cp "$ADC" "$STATE/pipeline.json"; chmod 600 "$STATE/pipeline.json"
  echo "ready: scripts/cloud-gcp.sh run"
}

run() {
  [ -f "$STATE/tap.json" ] || { echo "run scripts/cloud-gcp.sh up first" >&2; exit 1; }
  scripts/try.sh stop >/dev/null
  PUBSUB_EMULATOR_HOST= PUBSUB_PROJECT="$P" GCP_CREDENTIALS="$STATE/pipeline.json" \
    HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=${FAULT_AFTER:-120s} \
    docker compose -f reference/pubsub/compose.yaml up -d --build
  # Pub/Sub moves dead letters as its own service agent, which needs to
  # publish to the dead-letter topic and to read the subscription it moves
  # them from.
  agent=serviceAccount:service-$(g projects describe "$P" --format 'value(projectNumber)')@gcp-sa-pubsub.iam.gserviceaccount.com
  g pubsub topics add-iam-policy-binding readings-dead --member "$agent" --role roles/pubsub.publisher >/dev/null
  g pubsub subscriptions add-iam-policy-binding readings-store --member "$agent" --role roles/pubsub.subscriber >/dev/null
  HOPWAKE_RULES=../reference/pubsub/rules.yaml HOPWAKE_FLEET=../reference/pubsub/fleet.txt \
    HOPWAKE_NETWORK=hopwake-pubsub_default \
    TAP_PUBSUB_PROJECT="$P" PUBSUB_EMULATOR_HOST= HOPWAKE_GCP_CREDENTIALS="$STATE/tap.json" \
    docker compose -f deploy/compose.yaml up -d --build
  echo "waiting for the planted faults (about 5 minutes)…"
  sleep 300
  CHECK_WAIT=120 scripts/check-scenario.sh reference/pubsub/checks.env
}

down() {
  scripts/try.sh stop >/dev/null || true
  for s in telemetry-ingest readings-store readings-dead-keep hopwake-tap.telemetry hopwake-tap.readings hopwake-tap.readings-dead; do
    g pubsub subscriptions delete "$s" 2>/dev/null && echo "deleted subscription $s" || true
  done
  for t in telemetry readings readings-dead; do
    g pubsub topics delete "$t" 2>/dev/null && echo "deleted topic $t" || true
  done
  g projects remove-iam-policy-binding "$P" --member "serviceAccount:$SA" --role "projects/$P/roles/$ROLE" --condition None >/dev/null 2>&1 || true
  g iam service-accounts delete "$SA" 2>/dev/null && echo "deleted service account $SA" || true
  g iam roles delete "$ROLE" >/dev/null 2>&1 && echo "deleted role $ROLE (Google keeps it 7 days before it is gone)" || true
  rm -rf "$STATE"
  echo "left with the label app=hopwake:"
  g pubsub topics list --filter "labels.app=hopwake" --format "value(name)"
  g pubsub subscriptions list --filter "labels.app=hopwake" --format "value(name)"
}

case ${1:-} in
  up) up ;;
  run) run ;;
  capture) [ -f "$STATE/tap.json" ] || { echo "run scripts/cloud-gcp.sh up first" >&2; exit 1; }
    scripts/try.sh stop >/dev/null || true
    GCP_PROJECT=$P HOPWAKE_CLOUD_DIR=$STATE scripts/guide-capture.sh pubsub ;;
  down) down ;;
  *) sed -n '2,9p' "$0"; exit 2 ;;
esac
