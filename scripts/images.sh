#!/usr/bin/env bash
# Builds Hopwake's images (tap, journey, ingest) and the install bundle.
#
#   scripts/images.sh build [version]     build the images for this machine, tagged
#                                          $HOPWAKE_IMAGES/hopwake-<cmd>:<version> (default: dev)
#   scripts/images.sh bundle [version]    pack deploy/bundle into dist/hopwake-<version>.tar.gz
#   scripts/images.sh push <version>      build for amd64 and arm64 and push to $HOPWAKE_IMAGES
#                                          (publishing: only when the repository is published)
#
# HOPWAKE_IMAGES defaults to ghcr.io/psardana.
set -euo pipefail
cd "$(dirname "$0")/.."
{
images=${HOPWAKE_IMAGES:-ghcr.io/psardana}
cmd=${1:?usage: scripts/images.sh build|bundle|push [version]}
version=${2:-dev}

case $cmd in
  build)
    for c in tap journey ingest; do
      docker build -q -f deploy/go.Dockerfile --build-arg "CMD=$c" -t "$images/hopwake-$c:$version" . >/dev/null
      echo "built $images/hopwake-$c:$version"
    done ;;
  bundle)
    out=dist/hopwake-$version
    rm -rf "$out" && mkdir -p "$out"
    cp -R deploy/bundle/. "$out/"
    cp deploy/collector.yaml deploy/clickhouse-init.sh "$out/"
    find "$out" -name .keep -delete
    sed -i.bak "s/^HOPWAKE_VERSION=.*/HOPWAKE_VERSION=$version/" "$out/.env.example" && rm "$out/.env.example.bak"
    tar -C dist -czf "dist/hopwake-$version.tar.gz" "hopwake-$version"
    echo "dist/hopwake-$version.tar.gz" ;;
  push)
    [ "$version" != dev ] || { echo "push needs a version" >&2; exit 2; }
    for c in tap journey ingest; do
      docker buildx build --platform linux/amd64,linux/arm64 -f deploy/go.Dockerfile --build-arg "CMD=$c" \
        -t "$images/hopwake-$c:$version" -t "$images/hopwake-$c:latest" --push .
    done ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
exit
}
