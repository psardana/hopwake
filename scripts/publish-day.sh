#!/usr/bin/env bash
# Publish day: everything goes public at once, after every queued
# change has landed on main. docs/releasing.md is the checklist this follows.
#
#   scripts/publish-day.sh check [version]     read-only: is everything ready to publish?
#   scripts/publish-day.sh publish <version>   the publishing steps, each shown and confirmed first
#
# check changes nothing and pushes nothing; run it as often as you like.
# publish asks before every step that leaves this machine, and stops at the
# first one you decline or that fails.
set -uo pipefail
cd "$(dirname "$0")/.."

cmd=${1:-check}
version=${2:-}
repo=${HOPWAKE_REPO:-psardana/hopwake}
images=${HOPWAKE_IMAGES:-ghcr.io/psardana}
log=bin/publish && mkdir -p "$log"

# Earlier names of the reference scenarios, one per line, in a local list
# outside the repository (like the blocked words). They are not secret, but a
# published history that still carries them tells a reader more than the tree
# does; check reports them so the history to publish is chosen knowingly.
old_names=$(git rev-parse --git-path info/old-names)

failed=0 warned=0
row() { printf '%-44s %-6s %s\n' "$1" "$2" "$3"; }
ok() { row "$1" ok "${2:-}"; }
bad() { row "$1" FAIL "$2"; failed=$((failed + 1)); }
warn() { row "$1" warn "$2"; warned=$((warned + 1)); }

check() {
  echo "Publish-day check for $repo${version:+ $version} ($(git rev-parse --short HEAD) on $(git branch --show-current))"
  echo

  # 1. Everything queued has landed: no change on queue whose patch main lacks.
  if git rev-parse -q --verify main >/dev/null; then
    local left; left=$(git cherry main HEAD 2>/dev/null | grep -c '^+' || true)
    [ "$left" = 0 ] && ok "every queued change is on main" || bad "every queued change is on main" "$left still queued (commit desk)"
    git fetch -q origin main 2>/dev/null || true
    if git rev-parse -q --verify origin/main >/dev/null; then
      [ "$(git rev-parse main)" = "$(git rev-parse origin/main)" ] && ok "main matches origin/main" ||
        bad "main matches origin/main" "main and origin/main differ"
    fi
  else
    bad "every queued change is on main" "no main branch here"
  fi

  # 2. A clean tree, so what is checked is what gets published.
  [ -z "$(git status --porcelain)" ] && ok "working tree is clean" || bad "working tree is clean" "uncommitted changes"

  # 3. Every CI check, including the guides against their captured values.
  if scripts/ci.sh >"$log/ci.log" 2>&1; then ok "scripts/ci.sh" "$(tail -1 "$log/ci.log")"; else bad "scripts/ci.sh" "see $log/ci.log"; fi

  # 4. Blocked words in the tree and in all of main's history (messages and diffs).
  local words; words=$(git rev-parse --git-path info/blocked-words)
  if [ -s "$words" ]; then
    local n; n=$(git log -p --format='%H %an %s%n%b' main 2>/dev/null | grep -c -i -F -f "$words" || true)
    [ "$n" = 0 ] && ok "no blocked word in main's history" || bad "no blocked word in main's history" "$n lines; see docs/releasing.md, History"
  else
    warn "no blocked word in main's history" "no list at $words"
  fi

  # 5. Earlier scenario names: none in the tree, and how many in history.
  if [ -s "$old_names" ]; then
    local t h
    t=$(git grep -I -l -i -F -f "$old_names" -- . 2>/dev/null | wc -l | tr -d ' ')
    [ "$t" = 0 ] && ok "no earlier scenario name in the tree" || bad "no earlier scenario name in the tree" "$t files"
    h=$(git log -p --format=%s main 2>/dev/null | grep -c -i -F -f "$old_names" || true)
    [ "$h" = 0 ] && ok "no earlier scenario name in history" || warn "no earlier scenario name in history" "$h lines: choose the history to publish"
  else
    warn "no earlier scenario name in the tree" "no list at $old_names"
  fi

  # 6. Secrets: key material and well-known token shapes, in the tree and history.
  local secrets='BEGIN [A-Z ]*PRIVATE KEY|AKIA[0-9A-Z]{16}|SharedAccessKey=[A-Za-z0-9+/=]{20,}|gh[pousr]_[A-Za-z0-9]{30,}|xox[abpr]-[A-Za-z0-9-]{10,}|sk-[A-Za-z0-9]{32,}'
  local st sh
  st=$(git grep -I -c -E "$secrets" -- . ':!scripts/publish-day.sh' 2>/dev/null | wc -l | tr -d ' ')
  sh=$(git log -p --format= main 2>/dev/null | grep -v 'scripts/publish-day.sh' | grep -c -E "$secrets" || true)
  [ "$st$sh" = 00 ] && ok "no key or token in tree or history" || bad "no key or token in tree or history" "tree $st files, history $sh lines"

  # A built binary committed by mistake stays in the history for good.
  local big
  big=$(git rev-list --objects main | git cat-file --batch-check='%(objecttype) %(objectsize) %(rest)' | awk '$1 == "blob" && $2 > 5000000 {print $3}' | sort -u | tr '\n' ' ')
  [ -z "$big" ] && ok "no file over 5 MB in history" || bad "no file over 5 MB in history" "$big"

  # 7. Addresses: only test ones in files (CI checks the tree); commit authors become public.
  local authors; authors=$(git log --format='%ae' main 2>/dev/null | sort -u | grep -v -c -E 'noreply|hopwake\.test|example\.' || true)
  [ "$authors" = 0 ] && ok "commit authors use a no-reply address" ||
    warn "commit authors use a no-reply address" "$authors author address(es) will be public with the history"

  # 8. The files an open project needs.
  local f missing=""
  for f in LICENSE README.md CONTRIBUTING.md SECURITY.md CODE_OF_CONDUCT.md CHANGELOG.md \
           .github/ISSUE_TEMPLATE/bug_report.yml .github/pull_request_template.md .github/workflows/ci.yml; do
    [ -s "$f" ] || missing="$missing $f"
  done
  [ -z "$missing" ] && ok "community files present" || bad "community files present" "missing:$missing"

  # 9. What gets published builds: images, the bundle, the chart.
  local v=${version:-check}
  if scripts/images.sh build "$v" >"$log/images.log" 2>&1; then ok "images build" "$images/hopwake-{tap,journey,ingest}:$v"; else bad "images build" "see $log/images.log"; fi
  if scripts/images.sh bundle "$v" >"$log/bundle.log" 2>&1; then ok "install bundle packs" "dist/hopwake-$v.tar.gz"; else bad "install bundle packs" "see $log/bundle.log"; fi
  if command -v helm >/dev/null; then
    if helm lint deploy/helm/hopwake >"$log/helm.log" 2>&1 && helm package -d dist deploy/helm/hopwake >>"$log/helm.log" 2>&1; then
      ok "Helm chart lints and packs" "dist/hopwake-$(sed -n 's/^version: //p' deploy/helm/hopwake/Chart.yaml).tgz"
    else bad "Helm chart lints and packs" "see $log/helm.log"; fi
  else warn "Helm chart lints and packs" "helm not installed"; fi

  # 10. The version, if given, is new and matches the chart.
  if [ -n "$version" ]; then
    git rev-parse -q --verify "refs/tags/v$version" >/dev/null && bad "v$version is a new tag" "tag exists" || ok "v$version is a new tag"
    grep -q "^## \[$version\]" CHANGELOG.md && ok "CHANGELOG has a $version section" || warn "CHANGELOG has a $version section" "still Unreleased"
  fi

  echo
  echo "$failed failed, $warned to decide. Logs in $log/."
  [ "$failed" = 0 ]
}

confirm() { # confirm <what it does>
  printf '\n%s\nGo ahead? [y/N] ' "$1"
  local a; read -r a
  [ "$a" = y ] || [ "$a" = Y ] || { echo "Stopped before: $1"; exit 1; }
}

publish() {
  [ -n "$version" ] || { echo "usage: scripts/publish-day.sh publish <version>"; exit 2; }
  check || { echo; echo "Fix what failed first."; exit 1; }
  command -v gh >/dev/null || { echo "needs the GitHub CLI, signed in as the repository's owner"; exit 1; }

  confirm "1. Build Hopwake's images for amd64 and arm64 and push them to $images (scripts/images.sh push $version)."
  scripts/images.sh push "$version" || exit 1

  confirm "2. Push the Helm chart to oci://$images/charts."
  helm push "dist/hopwake-$(sed -n 's/^version: //p' deploy/helm/hopwake/Chart.yaml).tgz" "oci://$images/charts" || exit 1

  confirm "3. Tag v$version on main and push the tag to origin."
  git tag -a "v$version" main -m "Hopwake $version" && git push origin "v$version" || exit 1

  confirm "4. Make $repo public. Everything in its history becomes visible."
  gh repo edit "$repo" --visibility public --accept-visibility-change-consequences || exit 1

  confirm "5. Turn on private vulnerability reporting for $repo (SECURITY.md points to it)."
  gh api -X PUT "repos/$repo/private-vulnerability-reporting" || exit 1

  confirm "6. Create the GitHub release v$version with the install bundle attached."
  gh release create "v$version" "dist/hopwake-$version.tar.gz" --repo "$repo" --title "Hopwake $version" \
    --notes-file <(awk "/^## \\[$version\\]/{f=1;next} /^## /{f=0} f" CHANGELOG.md) || exit 1

  cat <<EOF

Done: images, chart, tag, public repository, private reporting, release.
Left by hand (each needs its own account; docs/releasing.md has the commands):
  the hooks to Maven Central, PyPI, npm, NuGet and crates.io.
EOF
}

case $cmd in
  check) check ;;
  publish) publish ;;
  *) sed -n '2,11p' "$0"; exit 2 ;;
esac
