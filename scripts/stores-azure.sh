#!/usr/bin/env bash
# The stores pipeline (reference/stores) with a real Azure Data Explorer in
# place of the emulator: readings go to an event hub, and Data Explorer takes
# them in by itself, through its own data connection, as a team's would.
# Hopwake and the rest of the pipeline run here.
#
#   scripts/stores-azure.sh up     a resource group with an Event Hubs namespace (Basic) and a
#                                  Data Explorer dev cluster (no SLA), tagged app=hopwake; ~15 minutes
#   scripts/stores-azure.sh run    runs the pipeline with its faults planted and prints what Hopwake says
#   scripts/stores-azure.sh down   deletes the resource group, and with it everything up made
#
# Costs about $0.40 an hour while up (the cluster's VM and Data Explorer's
# markup, in Germany West Central); up to down, budget two hours. The tap signs
# in to Data Explorer with your Azure CLI sign-in, as a token that lasts an
# hour; your user is made admin of the cluster's one database.
set -euo pipefail
# The whole script is one block, so bash reads it all before running any of
# it, and an edit to this file during a run cannot break that run.
{
cd "$(dirname "$0")/.."
LOC=${AZURE_LOCATION:-germanywestcentral}
RG=hopwake-adx
STATE=${HOPWAKE_CLOUD_DIR:-${TMPDIR:-/tmp}/hopwake-adx}
API=2023-08-15
TOKEN=hopwake-dev-checks
sub=$(az account show --query id -o tsv)
mkdir -p "$STATE"; chmod 700 "$STATE"
[ -f "$STATE/suffix" ] || openssl rand -hex 3 >"$STATE/suffix"
suffix=$(cat "$STATE/suffix")
NS=hopwake-adx-$suffix
CLUSTER=hopwakeadx$suffix
DB=Telemetry
cluster_id=/subscriptions/$sub/resourceGroups/$RG/providers/Microsoft.Kusto/clusters/$CLUSTER
uri() { az rest --method get --url "https://management.azure.com$cluster_id?api-version=$API" --query properties.uri -o tsv; }

# kusto <command>: a management command on the database, as the signed-in user.
kusto() {
  local u t
  u=$(uri)
  t=$(az account get-access-token --resource "$u" --query accessToken -o tsv)
  python3 - "$u/v1/rest/mgmt" "$DB" "$1" "$t" <<'PY'
import json, sys, urllib.request
url, db, csl, tok = sys.argv[1:5]
req = urllib.request.Request(url, data=json.dumps({"db": db, "csl": csl}).encode(),
    headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json"})
try:
    urllib.request.urlopen(req, timeout=120).read()
except urllib.error.HTTPError as e:
    sys.exit(f"{csl.split()[0]} {csl.split()[1]}: {e.code} {e.read()[:300]!r}")
PY
}

up() {
  az group create -n "$RG" -l "$LOC" --tags app=hopwake -o none
  echo "Event Hubs namespace $NS"
  az eventhubs namespace create -g "$RG" -n "$NS" -l "$LOC" --sku Basic --tags app=hopwake -o none
  az eventhubs eventhub create -g "$RG" --namespace-name "$NS" -n readings --partition-count 2 --retention-time 1 --cleanup-policy Delete -o none
  echo "Data Explorer cluster $CLUSTER (about 15 minutes)"
  az rest --method get --url "https://management.azure.com$cluster_id?api-version=$API" -o none 2>/dev/null || az rest --method put --url "https://management.azure.com$cluster_id?api-version=$API" --body "$(cat <<JSON
{"location": "$LOC", "tags": {"app": "hopwake"},
 "sku": {"name": "Dev(No SLA)_Standard_D11_v2", "tier": "Basic", "capacity": 1},
 "identity": {"type": "SystemAssigned"}}
JSON
)" -o none
  until [ "$(az rest --method get --url "https://management.azure.com$cluster_id?api-version=$API" --query properties.state -o tsv)" = Running ]; do sleep 30; done
  az rest --method put --url "https://management.azure.com$cluster_id/databases/$DB?api-version=$API" \
    --body "{\"location\": \"$LOC\", \"kind\": \"ReadWrite\", \"properties\": {\"softDeletePeriod\": \"P1D\"}}" -o none
  until [ "$(az rest --method get --url "https://management.azure.com$cluster_id/databases/$DB?api-version=$API" --query properties.provisioningState -o tsv 2>/dev/null)" = Succeeded ]; do sleep 10; done
  # The signed-in user may create the table; the tap reads with the same
  # sign-in. Azure makes whoever created the cluster its admin already, in
  # which case this is refused as a duplicate.
  me=$(az ad signed-in-user show --query id -o tsv); tenant=$(az account show --query tenantId -o tsv)
  az rest --method put --url "https://management.azure.com$cluster_id/databases/$DB/principalAssignments/hopwake-admin?api-version=$API" \
    --body "{\"properties\": {\"principalId\": \"$me\", \"principalType\": \"User\", \"role\": \"Admin\", \"tenantId\": \"$tenant\"}}" -o none 2>/dev/null \
    || echo "  (your user is an admin already)"
  sleep 30
  kusto '.create-merge table Readings (device:string, seq:long, ts:datetime)'
  kusto ".create-or-alter table Readings ingestion json mapping 'reading' '[{\"column\":\"device\",\"Properties\":{\"Path\":\"\$.device\"}},{\"column\":\"seq\",\"Properties\":{\"Path\":\"\$.seq\"}},{\"column\":\"ts\",\"Properties\":{\"Path\":\"\$.time\"}}]'"
  kusto '.alter table Readings policy ingestiontime true'
  # Small batches, so a reading is in the table within about 20 seconds.
  kusto ".alter table Readings policy ingestionbatching '{\"MaximumBatchingTimeSpan\": \"00:00:10\", \"MaximumNumberOfItems\": 500, \"MaximumRawDataSizeMB\": 100}'"
  # The cluster reads the event hub with its own identity.
  hub_id=/subscriptions/$sub/resourceGroups/$RG/providers/Microsoft.EventHub/namespaces/$NS/eventhubs/readings
  principal=$(az rest --method get --url "https://management.azure.com$cluster_id?api-version=$API" --query identity.principalId -o tsv)
  az role assignment create --assignee-object-id "$principal" --assignee-principal-type ServicePrincipal \
    --role "Azure Event Hubs Data Receiver" --scope "$hub_id" -o none
  az rest --method put --url "https://management.azure.com$cluster_id/databases/$DB/dataConnections/readings?api-version=$API" --body "$(cat <<JSON
{"location": "$LOC", "kind": "EventHub",
 "properties": {"eventHubResourceId": "$hub_id", "consumerGroup": "\$Default", "tableName": "Readings",
   "mappingRuleName": "reading", "dataFormat": "JSON", "managedIdentityResourceId": "$cluster_id"}}
JSON
)" -o none
  echo "ready: scripts/stores-azure.sh run"
}

run() {
  local u hub t rules
  u=$(uri)
  hub="$(az eventhubs namespace authorization-rule keys list -g "$RG" --namespace-name "$NS" --authorization-rule-name RootManageSharedAccessKey --query primaryConnectionString -o tsv);EntityPath=readings"
  t=$(az account get-access-token --resource "$u" --query accessToken -o tsv)
  # The scenario's rules, on the real cluster's database, allowing a minute
  # for Data Explorer, which takes readings in in batches.
  rules=$STATE/rules.yaml
  python3 - reference/stores/rules.yaml "$rules" <<'PY'
import sys
s = open(sys.argv[1]).read()
s = s.replace("database: NetDefaultDB", "database: Telemetry").replace("lag: 5s\n    device_field: device\n    seq_field: seq\n    as_type: reading\nroutes", "lag: 30s\n    device_field: device\n    seq_field: seq\n    as_type: reading\nroutes")
s = s.replace("""      - hop: store:explorer
        label: Data Explorer
""", """      - hop: store:explorer
        label: Data Explorer
        takes: 1m
""")
open(sys.argv[2], "w").write(s)
PY
  scripts/try.sh stop >/dev/null 2>&1 || true
  # The emulator is not started here (EXPLORER_HERE=0); its licence variable
  # only has to be set for the compose file to read.
  EXPLORER_HERE=0 ACCEPT_EULA=N EXPLORER_EVENTHUB="$hub" HOPWAKE_OTLP_ENDPOINT=http://collector:4318 HOPWAKE_API=http://journey:8090 FAULT_AFTER=120s \
    docker compose -f reference/stores/compose.yaml up -d --build >"$STATE/compose.log" 2>&1 || { tail -5 "$STATE/compose.log" >&2; exit 1; }
  HOPWAKE_RULES="$rules" HOPWAKE_FLEET=../reference/stores/fleet.txt \
    HOPWAKE_STORE_POSTGRES=postgres://hopwake_read:hopwake-read@warehouse-db:5432/warehouse \
    HOPWAKE_STORE_ADX="Data Source=$u;User Token=$t" \
    HOPWAKE_NETWORK=hopwake-stores_default docker compose -f deploy/compose.yaml up -d --build >"$STATE/compose.log" 2>&1 || { tail -5 "$STATE/compose.log" >&2; exit 1; }
  until curl -sf -o /dev/null -H "Authorization: Bearer $TOKEN" http://localhost:8090/api/fleet; do sleep 3; done
  echo "Running; the faults begin two minutes in. Looking in seven minutes."
  sleep 420
  {
    echo "Stores pipeline with a real Azure Data Explorer ($u, Dev(No SLA)_Standard_D11_v2) taking readings from Event Hubs through its own data connection; $(date -u +'%d %B %Y %H:%M UTC')."
    echo "Planted from two minutes in: Data Explorer's ingestion leaves dev-05 out, the warehouse's dev-06."
    echo
    docker logs hopwake-tap-1 2>&1 | grep -E "store:|hop events since" | tail -3
    echo
    curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8090/api/fleet | python3 -c "
import json, sys
d = json.load(sys.stdin)
for x in d['devices']:
    chans = '; '.join('%s %s%s' % (c['route'], c['state'], (' at ' + c['stopped_at']) if c.get('stopped_at') else '') for c in x.get('channels') or [])
    print('%-8s %-8s %s' % (x['device'], x['state'], chans or x.get('stopped_at') or ''))
"
  } | tee "$STATE/result.txt"
  [ -n "${KEEP:-}" ] || { ACCEPT_EULA=N docker compose -f reference/stores/compose.yaml down -v >/dev/null 2>&1; docker compose -f deploy/compose.yaml down -v >/dev/null 2>&1; }
}

down() {
  az group delete -n "$RG" --yes
  echo "left in $RG:"
  az resource list -g "$RG" -o tsv 2>/dev/null || echo "  nothing: the group is gone"
}

case ${1:-} in
  up) up ;;
  run) run ;;
  down) down ;;
  *) sed -n '2,16p' "$0"; exit 2 ;;
esac
exit
}
