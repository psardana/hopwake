#!/usr/bin/env bash
# Every check Hopwake has, in one command, run locally before changes land.
#
#   scripts/ci.sh            everything: Go, the journey service's queries on
#                            ClickHouse (Docker), the page, scripts, Compose
#                            files, blocked words, and every hook in every language
#   scripts/ci.sh --quick    the same without the hooks in other languages
#                            (about fifteen seconds)
#   scripts/ci.sh --images   everything, and builds the Docker images too
#   scripts/ci.sh --install-hook
#                            run --quick before every git push from this clone
#
# Each check's output goes to bin/ci/<check>.log; the summary says which
# failed and where to look. Exits non-zero if any check failed. Blocked words
# are read from .git/info/blocked-words, one per line, if it exists.
set -uo pipefail
cd "$(dirname "$0")/.."

quick=false images=false
for a in "$@"; do
  case $a in
    --quick) quick=true ;;
    --images) images=true ;;
    --install-hook)
      hook=$(git rev-parse --git-path hooks)/pre-push
      printf '#!/bin/sh\n# Installed by scripts/ci.sh --install-hook\nexec "$(git rev-parse --show-toplevel)/scripts/ci.sh" --quick\n' >"$hook"
      chmod +x "$hook"
      echo "installed $hook: every push from this clone runs scripts/ci.sh --quick first"
      exit 0 ;;
    *) echo "unknown option $a"; exit 2 ;;
  esac
done

logs=bin/ci
rm -rf "$logs" && mkdir -p "$logs"
names=() results=() times=()

check() { # name, then the command; its output goes to the log
  local name=$1; shift
  local slug=${name//[^a-zA-Z0-9]/-}; local log="$logs/${slug//--/-}.log" t0=$SECONDS
  printf '%-34s' "$name"
  if "$@" >"$log" 2>&1; then
    printf 'ok    %3ss\n' $((SECONDS - t0)); results+=(ok)
  else
    printf 'FAIL  %3ss  %s\n' $((SECONDS - t0)) "$log"; results+=(FAIL)
  fi
  names+=("$name") times+=($((SECONDS - t0)))
}

# Only what the repository holds: local folders such as scenarios/ stay out.
gopkgs() { go list ./... | grep -v '/scenarios/'; }

check "go: formatted" sh -c 'out=$(gofmt -l $(git ls-files "*.go")); [ -z "$out" ] || { echo "not gofmt-ed:"; echo "$out"; exit 1; }'
check "go: modules tidy" sh -c 'cp go.mod /tmp/ci-go.mod.$$ && cp go.sum /tmp/ci-go.sum.$$ && go mod tidy; cmp -s go.mod /tmp/ci-go.mod.$$ && cmp -s go.sum /tmp/ci-go.sum.$$; r=$?; [ $r -eq 0 ] || diff /tmp/ci-go.mod.$$ go.mod; cp /tmp/ci-go.mod.$$ go.mod; cp /tmp/ci-go.sum.$$ go.sum; rm -f /tmp/ci-go.*.$$; exit $r'
check "go: vet" sh -c 'go vet $(go list ./... | grep -v /scenarios/)'
check "go: tests" sh -c 'go test -count=1 $(go list ./... | grep -v /scenarios/)'
check "go: tests with the race detector" sh -c 'go test -race -count=1 ./internal/... ./cmd/...'
check "go: builds every command" go build -o /dev/null ./cmd/...
# The journey service's queries against a throwaway ClickHouse in Docker
# (cmd/journey/db_test.go); skipped by plain go test.
if ! $quick; then
  check "journey: queries on ClickHouse" sh -c 'HOPWAKE_DB_TESTS=require go test -count=1 -run "^TestDB" ./cmd/journey'
fi

# The journey view and the projects overview: their scripts must parse.
# Every scenario guide matches the values it was captured with
# (docs/guides; go run ./cmd/guidedoc capture and render).
check "guides: match captured values" go run ./cmd/guidedoc check

check "page: script parses" node -e '
  const fs = require("fs");
  for (const f of ["cmd/journey/web/index.html", "cmd/journey/web/projects.html"]) {
    const html = fs.readFileSync(f, "utf8");
    for (const [, js] of html.matchAll(/<script>([\s\S]*?)<\/script>/g)) new Function(js);
  }'

check "scripts: bash syntax" sh -c 'for f in $(git ls-files "*.sh"); do bash -n "$f" || exit 1; done'
if command -v shellcheck >/dev/null; then
  check "scripts: shellcheck" sh -c 'shellcheck -S warning $(git ls-files "*.sh")'
fi

if command -v helm >/dev/null; then
  check "helm: chart renders" sh -c 'helm lint deploy/helm/hopwake --strict --set secretValues.machine-token=t,secretValues.session-key=k,secretValues.clickhouse-admin-password=a,secretValues.clickhouse-collector-password=c,secretValues.clickhouse-journey-password=j >/dev/null && helm template t deploy/helm/hopwake --set existingSecret=s >/dev/null'
fi

check "compose: files are valid" sh -c '
  for f in $(git ls-files "*compose.yaml"); do
    # Validating starts nothing, so a licence the file asks for is declined
    # here, and the cloud runs get stand-in names in place of their real ones.
    ACCEPT_EULA=N IOT_ENDPOINT=x HOPWAKE_CERTS=. AWS_REGION=x READ_ACCESS_KEY_ID=x READ_SECRET_ACCESS_KEY=x \
      READ_SESSION_TOKEN=x IOTHUB_HOST=x IOTHUB_GROUP_KEY=x EVENTHUBS_KAFKA=x EVENTHUBS_CONNECTION_STRING=x \
      REGISTRY=x TAG=x DATA_IP=127.0.0.1 PUBLIC_URL=x EVENTHUBS_LISTEN=x CLICKHOUSE_ADMIN_PASSWORD=x \
      CLICKHOUSE_COLLECTOR_PASSWORD=x CLICKHOUSE_JOURNEY_PASSWORD=x TAP_TOKEN_AZURE=x HOOK_TOKEN_AZURE=x \
      TAP_TOKEN_ENERGY=x HOOK_TOKEN_ENERGY=x IOTHUB_BUILTIN_READ=x HOPWAKE_MACHINE_TOKEN=x HOPWAKE_PUBLIC_URL=x HOPWAKE_SESSION_KEY=x \
      docker compose -f "$f" config -q || { echo "invalid: $f"; exit 1; }
  done'

# No real person's e-mail address in tracked files: deployments keep theirs
# in their secrets (ADR 0032, 0033). Test and example domains are fine.
check "e-mail: only test addresses" sh -c '
  hits=$(git grep -n -I -o -E "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}" -- . ":!*.lock" ":!*-lock.json" ":!go.sum" \
    | grep -v -E "@([A-Za-z0-9-]+\.)*(hopwake\.test|example\.(org|com|net))$" || true)
  [ -z "$hits" ] || { echo "e-mail addresses that are not test ones:"; echo "$hits"; exit 1; }'

# Words that must not appear in tracked files or in the commit messages not
# yet on main, one per line, in a local list outside the repository.
words_file=$(git rev-parse --git-path info/blocked-words)
if [ -s "$words_file" ]; then
  check "words: none of the blocked ones" sh -c '
    hits=$(git grep -n -i -F -f "$1" -- . || true)
    msgs=""; git rev-parse -q --verify main >/dev/null && msgs=$(git log --format="%h %s%n%b" main..HEAD | grep -i -F -f "$1" || true)
    [ -z "$hits$msgs" ] || { echo "$hits"; echo "$msgs"; exit 1; }' _ "$words_file"
fi

if ! $quick; then
  check "hooks: every language" scripts/check-hooks.sh
else
  check "hooks: go" scripts/check-hooks.sh go
fi

if $images; then
  check "images: reference and Hopwake" sh -c 'docker compose -f reference/compose.yaml build -q && docker compose -f deploy/compose.yaml build -q'
fi

failed=0
for r in "${results[@]}"; do [ "$r" = FAIL ] && failed=$((failed + 1)); done
echo
if [ $failed -gt 0 ]; then
  echo "$failed of ${#results[@]} checks failed; logs in $logs/"
  exit 1
fi
echo "all ${#results[@]} checks passed in ${SECONDS}s"
