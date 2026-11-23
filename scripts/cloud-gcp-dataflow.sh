#!/usr/bin/env bash
# The Pub/Sub, Dataflow and BigQuery pipeline (reference/dataflow) on a real
# Google Cloud project, with Hopwake itself on GKE Autopilot:
#
#   scripts/cloud-gcp-dataflow.sh up     a network, a GKE Autopilot cluster, an Artifact Registry repository,
#                                        a bucket for Dataflow, the topics, subscription and BigQuery table,
#                                        and two service accounts; ~15 minutes
#   scripts/cloud-gcp-dataflow.sh run    builds and pushes Hopwake's images, installs the Helm chart, launches the
#                                        job on Dataflow, runs the devices here, then the shared checks
#   scripts/cloud-gcp-dataflow.sh down   deletes everything up and run made, and lists anything left with the label
#
# Needs gcloud (signed in, with application default credentials), kubectl,
# helm, Docker and Go, and GCP_PROJECT, a project with billing on that you may
# change. Everything that takes labels is labelled app=hopwake.
#
# The tap signs in with no key: its Kubernetes service account is given its
# Google Cloud roles directly (Workload Identity Federation for GKE): the
# custom role hopwakeTap (the Pub/Sub tap's four permissions) and BigQuery
# data viewer on the dataset and job user on the project. The job's workers
# run as the service account hopwake-dataflow and send the hook's marks to
# the collector, and fetch the capture list from the journey service,
# through internal load balancers in the same network.
#
# Costs about $0.40 an hour while up in europe-west3 (Dataflow's one
# streaming worker most of it, then the cluster's pods and the load
# balancer); the cluster fee is covered by Google's free tier for one
# Autopilot cluster. Up to down, budget two hours: about $1.
set -euo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."
P=${GCP_PROJECT:?set GCP_PROJECT to the project to run in}
REGION=${GCP_REGION:-europe-west3}
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-gcp-dataflow}
NS=hopwake
ADC=${CLOUDSDK_CONFIG:-$HOME/.config/gcloud}/application_default_credentials.json
mkdir -p "$STATE"; chmod 700 "$STATE"
[ -f "$STATE/suffix" ] || openssl rand -hex 3 >"$STATE/suffix"
SUFFIX=$(cat "$STATE/suffix")
BUCKET=hopwake-dataflow-$SUFFIX
REPO=$REGION-docker.pkg.dev/$P/hopwake-run
JOB_SA=hopwake-dataflow@$P.iam.gserviceaccount.com
g() { gcloud --project "$P" --quiet "$@"; }
# kubectl signs in to GKE through gcloud's gke-gcloud-auth-plugin, which
# lives beside gcloud (gcloud components install gke-gcloud-auth-plugin).
PATH="$(dirname "$(readlink -f "$(command -v gcloud)")"):$PATH"
num() { g projects describe "$P" --format 'value(projectNumber)'; }
tap_principal() { echo "principal://iam.googleapis.com/projects/$(num)/locations/global/workloadIdentityPools/$P.svc.id.goog/subject/ns/$NS/sa/hopwake-tap"; }
token() { [ -f "$STATE/$1" ] || openssl rand -hex 24 >"$STATE/$1"; cat "$STATE/$1"; }
sha() { printf %s "$1" | shasum -a 256 | cut -d' ' -f1; }

up() {
  [ -f "$ADC" ] || { echo "no application default credentials: run gcloud auth application-default login" >&2; exit 1; }
  echo "APIs"
  # Turning on the Compute Engine API makes a default network if the
  # project had none; down deletes it again.
  if ! g services list --enabled --filter 'config.name=compute.googleapis.com' --format 'value(config.name)' | grep -q compute; then
    touch "$STATE/made-default-network"
  fi
  g services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com dataflow.googleapis.com \
    pubsub.googleapis.com bigquery.googleapis.com storage.googleapis.com iamcredentials.googleapis.com
  echo "network hopwake ($REGION)"
  g compute networks describe hopwake >/dev/null 2>&1 || g compute networks create hopwake --subnet-mode custom >/dev/null
  g compute networks subnets describe hopwake --region "$REGION" >/dev/null 2>&1 || \
    g compute networks subnets create hopwake --network hopwake --region "$REGION" --range 10.10.0.0/20 --enable-private-ip-google-access >/dev/null
  # Inside the network only: Dataflow's workers to each other and to the
  # collector's internal load balancer.
  g compute firewall-rules describe hopwake-internal >/dev/null 2>&1 || \
    g compute firewall-rules create hopwake-internal --network hopwake --allow tcp,udp,icmp --source-ranges 10.0.0.0/8 >/dev/null
  echo "repository hopwake-run, bucket $BUCKET"
  g artifacts repositories describe hopwake-run --location "$REGION" >/dev/null 2>&1 || \
    g artifacts repositories create hopwake-run --repository-format docker --location "$REGION" --labels app=hopwake >/dev/null
  g storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 || \
    g storage buckets create "gs://$BUCKET" --location "$REGION" --uniform-bucket-level-access >/dev/null
  g storage buckets update "gs://$BUCKET" --update-labels app=hopwake >/dev/null
  echo "topics, subscription and table"
  go build -o "$STATE/dataflowsetup" ./reference/dataflowsetup
  GOOGLE_APPLICATION_CREDENTIALS=$ADC PUBSUB_PROJECT=$P BIGQUERY_LOCATION=$REGION "$STATE/dataflowsetup"
  echo "the job's service account"
  g iam service-accounts describe "$JOB_SA" >/dev/null 2>&1 || g iam service-accounts create hopwake-dataflow --display-name "Hopwake reference: Dataflow job" >/dev/null
  for r in roles/dataflow.worker roles/pubsub.subscriber roles/pubsub.publisher roles/pubsub.viewer roles/bigquery.dataEditor roles/storage.objectAdmin; do
    g projects add-iam-policy-binding "$P" --member "serviceAccount:$JOB_SA" --role "$r" --condition None >/dev/null
  done
  # The cluster first: its workload identity pool, which the tap's grants
  # name, comes with it.
  echo "GKE Autopilot cluster hopwake (about 10 minutes)"
  g container clusters describe hopwake --region "$REGION" >/dev/null 2>&1 || \
    g container clusters create-auto hopwake --region "$REGION" --network hopwake --subnetwork hopwake --labels app=hopwake >/dev/null
  g container clusters get-credentials hopwake --region "$REGION" >/dev/null
  echo "the tap's roles, for its Kubernetes service account"
  if ! g iam roles describe hopwakeTap >/dev/null 2>&1 || [ "$(g iam roles describe hopwakeTap --format 'value(deleted)')" = True ]; then
    g iam roles undelete hopwakeTap >/dev/null 2>&1 || g iam roles create hopwakeTap --title "Hopwake tap" \
      --description "Read Pub/Sub topics through subscriptions of its own" \
      --permissions pubsub.subscriptions.create,pubsub.subscriptions.get,pubsub.subscriptions.consume,pubsub.topics.attachSubscription >/dev/null
  fi
  local who; who=$(tap_principal)
  g projects add-iam-policy-binding "$P" --member "$who" --role "projects/$P/roles/hopwakeTap" --condition None >/dev/null
  g projects add-iam-policy-binding "$P" --member "$who" --role roles/bigquery.jobUser --condition None >/dev/null
  # Data viewer on the one dataset; on the project if the dataset's own
  # policy cannot take it.
  bq --project_id="$P" add-iam-policy-binding --member="$who" --role=roles/bigquery.dataViewer "$P:telemetry" >/dev/null 2>&1 \
    || g projects add-iam-policy-binding "$P" --member "$who" --role roles/bigquery.dataViewer --condition None >/dev/null
  # GKE's nodes pull Hopwake's images as the project's default compute account.
  g artifacts repositories add-iam-policy-binding hopwake-run --location "$REGION" \
    --member "serviceAccount:$(num)-compute@developer.gserviceaccount.com" --role roles/artifactregistry.reader >/dev/null
  echo "ready: scripts/cloud-gcp-dataflow.sh run"
}

run() {
  [ -f "$STATE/dataflowsetup" ] || { echo "run scripts/cloud-gcp-dataflow.sh up first" >&2; exit 1; }
  local tag; tag=$(date +%Y%m%d%H%M%S)-$(git rev-parse --short HEAD)
  echo "images $REPO/hopwake-{tap,journey}:$tag (linux/amd64)"
  g auth configure-docker "$REGION-docker.pkg.dev" >/dev/null 2>&1
  for c in tap journey; do
    docker buildx build -q --platform linux/amd64 -f deploy/go.Dockerfile --build-arg CMD=$c -t "$REPO/hopwake-$c:$tag" --push . >/dev/null
  done
  echo "Hopwake on GKE"
  g container clusters get-credentials hopwake --region "$REGION" >/dev/null
  kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS" >/dev/null
  local tap checks hookt
  tap=$(token tap-token); checks=$(token checks-token); hookt=$(token hook-token)
  kubectl -n "$NS" delete secret hopwake-secrets --ignore-not-found >/dev/null
  kubectl -n "$NS" create secret generic hopwake-secrets \
    --from-literal=machine-token="$tap" --from-literal=sender-readings-job="$hookt" \
    --from-literal=session-key="$(openssl rand -base64 32)" \
    --from-literal=clickhouse-admin-password="$(token ch-admin)" --from-literal=clickhouse-collector-password="$(token ch-collector)" \
    --from-literal=clickhouse-journey-password="$(token ch-journey)" \
    --from-literal=store-bigquery="project=$P;location=$REGION" >/dev/null
  cat >"$STATE/values.yaml" <<YAML
image: {registry: $REPO, tag: "$tag", pullPolicy: IfNotPresent}
existingSecret: hopwake-secrets
publicURL: http://localhost:18090
config:
  fleet: |
$(sed 's/^/    /' reference/dataflow/fleet.txt)
  rules: |
$(sed 's/^/    /' reference/dataflow/rules.yaml)
  access: |
    projects:
      dataflow: {viewers: [], watchers: []}
    tokens:
      - {name: tap, projects: [dataflow], roles: [writer, tap], sha256: "$(sha "$tap")"}
      - {name: readings-job, projects: [dataflow], roles: [writer, tap], sha256: "$(sha "$hookt")"}
      - {name: checks, projects: [dataflow], roles: [viewer, watcher], sha256: "$(sha "$checks")"}
tap:
  pubsub: {project: $P, name: hopwake-tap}
  serviceAccount: {create: true, name: hopwake-tap}
journey:
  service: {type: LoadBalancer, port: 8090, annotations: {networking.gke.io/load-balancer-type: Internal}}
collector:
  senders: [readings-job]
  service: {type: LoadBalancer, port: 4318, annotations: {networking.gke.io/load-balancer-type: Internal}}
YAML
  helm upgrade --install hopwake deploy/helm/hopwake -n "$NS" -f "$STATE/values.yaml" --wait --timeout 15m >/dev/null
  local ilb=""
  for _ in $(seq 1 60); do
    ilb=$(kubectl -n "$NS" get svc hopwake-collector -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)
    [ -n "$ilb" ] && break; sleep 10
  done
  [ -n "$ilb" ] || { echo "the collector's internal load balancer has no address" >&2; exit 1; }
  local api=""
  for _ in $(seq 1 60); do
    api=$(kubectl -n "$NS" get svc hopwake-journey -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || true)
    [ -n "$api" ] && break; sleep 10
  done
  [ -n "$api" ] || { echo "the journey service's internal load balancer has no address" >&2; exit 1; }
  echo "  collector at $ilb, journey service at $api (internal)"
  echo "the job on Dataflow"
  docker build -q -f reference/dataflow/job/Dockerfile -t hopwake-dataflow-job . >/dev/null
  docker run --rm -v "$ADC:/adc.json:ro" -e GOOGLE_APPLICATION_CREDENTIALS=/adc.json hopwake-dataflow-job \
    --runner=DataflowRunner --project="$P" --region="$REGION" --jobName=hopwake-readings \
    --tempLocation="gs://$BUCKET/tmp" --stagingLocation="gs://$BUCKET/staging" \
    --serviceAccount="$JOB_SA" --network=hopwake --subnetwork="regions/$REGION/subnetworks/hopwake" \
    --workerMachineType=e2-standard-2 --numWorkers=1 --maxNumWorkers=1 --enableStreamingEngine \
    --labels='{"app":"hopwake"}' \
    --hopwakeTenant=dataflow --hopwakeEndpoint="http://$ilb:4318" --hopwakeToken="$hookt" --hopwakeApi="http://$api:8090" >"$STATE/job-launch.log" 2>&1 \
    || { tail -20 "$STATE/job-launch.log" >&2; exit 1; }
  echo "  waiting for the job to run"
  for _ in $(seq 1 60); do
    [ "$(g dataflow jobs list --region "$REGION" --status active --filter 'name=hopwake-readings' --format 'value(state)' | head -1)" = Running ] && break
    sleep 10
  done
  echo "devices here, publishing to the real topic; faults from ${FAULT_AFTER:-300s}"
  go build -o "$STATE/pubsubsim" ./reference/pubsubsim
  GOOGLE_APPLICATION_CREDENTIALS=$ADC PUBSUB_PROJECT=$P FAULT_AFTER=${FAULT_AFTER:-300s} MOVED_DEVICES=dev-03 TEXT_DEVICES=dev-07 \
    "$STATE/pubsubsim" >"$STATE/devices.log" 2>&1 &
  echo $! >"$STATE/devices.pid"
  kubectl -n "$NS" port-forward svc/hopwake-journey 18090:8090 >/dev/null 2>&1 &
  echo $! >"$STATE/port-forward.pid"
  echo "waiting for the planted faults (about 8 minutes)…"
  sleep 480
  API=http://localhost:18090 HOPWAKE_CHECKS_TOKEN=$checks CHECK_WAIT=180 scripts/check-scenario.sh reference/dataflow/checks.env | tee "$STATE/checks.txt"
}

down() {
  for f in devices port-forward; do [ -f "$STATE/$f.pid" ] && kill "$(cat "$STATE/$f.pid")" 2>/dev/null || true; done
  local id
  for id in $(g dataflow jobs list --region "$REGION" --status active --filter 'name=hopwake-readings' --format 'value(id)' 2>/dev/null); do
    g dataflow jobs cancel "$id" --region "$REGION" >/dev/null && echo "cancelled Dataflow job $id"
  done
  # Hopwake and its volume first: a cluster's disks outlive it.
  if g container clusters get-credentials hopwake --region "$REGION" >/dev/null 2>&1; then
    helm uninstall hopwake -n "$NS" --wait >/dev/null 2>&1 || true
    kubectl -n "$NS" delete pvc --all --wait=true >/dev/null 2>&1 && echo "deleted Hopwake's volumes"
  fi
  g container clusters delete hopwake --region "$REGION" >/dev/null 2>&1 && echo "deleted cluster hopwake" || true
  local d
  for d in $(g compute disks list --filter 'name~^pvc- AND labels.goog-k8s-cluster-name=hopwake' --format 'value(name,zone.basename())' 2>/dev/null | tr '\t' ':'); do
    g compute disks delete "${d%%:*}" --zone "${d##*:}" >/dev/null 2>&1 && echo "deleted disk ${d%%:*}"
  done
  g artifacts repositories delete hopwake-run --location "$REGION" >/dev/null 2>&1 && echo "deleted repository hopwake-run" || true
  g storage rm -r "gs://$BUCKET" >/dev/null 2>&1 && echo "deleted bucket $BUCKET" || true
  for s in telemetry-dataflow readings-dead-keep hopwake-tap.telemetry hopwake-tap.readings-dead; do
    g pubsub subscriptions delete "$s" >/dev/null 2>&1 && echo "deleted subscription $s" || true
  done
  for t in telemetry readings-dead; do g pubsub topics delete "$t" >/dev/null 2>&1 && echo "deleted topic $t" || true; done
  bq --project_id="$P" rm -r -f -d telemetry >/dev/null 2>&1 && echo "deleted dataset telemetry" || true
  local who; who=$(tap_principal)
  for r in "projects/$P/roles/hopwakeTap" roles/bigquery.jobUser roles/bigquery.dataViewer; do
    g projects remove-iam-policy-binding "$P" --member "$who" --role "$r" --condition None >/dev/null 2>&1 || true
  done
  for r in roles/dataflow.worker roles/pubsub.subscriber roles/pubsub.publisher roles/pubsub.viewer roles/bigquery.dataEditor roles/storage.objectAdmin; do
    g projects remove-iam-policy-binding "$P" --member "serviceAccount:$JOB_SA" --role "$r" --condition None >/dev/null 2>&1 || true
  done
  g iam service-accounts delete "$JOB_SA" >/dev/null 2>&1 && echo "deleted service account hopwake-dataflow" || true
  g iam roles delete hopwakeTap >/dev/null 2>&1 && echo "deleted role hopwakeTap (Google keeps it 7 days before it is gone)" || true
  g compute firewall-rules delete hopwake-internal >/dev/null 2>&1 && echo "deleted firewall rule hopwake-internal" || true
  # The cluster's internal load balancer goes with the cluster; the subnet
  # and network once nothing uses them.
  for _ in $(seq 1 30); do
    g compute networks subnets delete hopwake --region "$REGION" >/dev/null 2>&1 && { echo "deleted subnet hopwake"; break; }
    sleep 20
  done
  g compute networks delete hopwake >/dev/null 2>&1 && echo "deleted network hopwake" || true
  # Turning on the Compute Engine API makes a default network in a project
  # that had none; up made it, so it goes too, unless something else uses it.
  if [ -f "$STATE/made-default-network" ]; then
    for f in $(g compute firewall-rules list --filter 'network~/default$' --format 'value(name)' 2>/dev/null); do
      g compute firewall-rules delete "$f" >/dev/null 2>&1 || true
    done
    g compute networks delete default >/dev/null 2>&1 && echo "deleted network default (made when the Compute Engine API was turned on)" || true
  fi
  rm -rf "$STATE"
  echo "left with the label app=hopwake:"
  g pubsub topics list --filter "labels.app=hopwake" --format "value(name)"
  g container clusters list --filter "resourceLabels.app=hopwake" --format "value(name)" 2>/dev/null
  g dataflow jobs list --region "$REGION" --status active --format "value(name)" 2>/dev/null
  g storage buckets list --filter "labels.app=hopwake" --format "value(name)" 2>/dev/null
  bq --project_id="$P" ls --format=csv 2>/dev/null | tail -n +2
}

case ${1:-} in
  up) up ;;
  run) run ;;
  down) down ;;
  *) sed -n '2,26p' "$0"; exit 2 ;;
esac
exit
}
