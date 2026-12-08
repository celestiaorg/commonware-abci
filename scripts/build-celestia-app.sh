#!/usr/bin/env bash
# Build celestia-app (standalone, without the multiplexer) -> build/celestia-appd.
#
# The standalone binary embeds only the latest app version, so devnets start at that version
# (no upgrades from older app versions). It runs as a plain ABCI server with
#   celestia-appd start --with-comet=false --transport socket --address tcp://... --force-no-bbr
# (scripts/devnet.sh passes these when DENOM=utia APP_START_FLAGS=--force-no-bbr are set; see
# README "Running celestia-app").
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
VERSION=${CELESTIA_APP_VERSION:-v11.0.0}
SRC=${CELESTIA_APP_SRC:-$ROOT/build/celestia-app-src}
if [ ! -d "$SRC/.git" ]; then
  git clone --quiet --depth 1 --branch "$VERSION" https://github.com/celestiaorg/celestia-app "$SRC"
else
  git -C "$SRC" fetch --quiet --depth 1 origin tag "$VERSION"
  git -C "$SRC" checkout --quiet "$VERSION"
fi
make -C "$SRC" build-standalone
mkdir -p "$ROOT/build"
cp "$SRC/build/celestia-appd" "$ROOT/build/celestia-appd"
"$ROOT/build/celestia-appd" version
echo "built $ROOT/build/celestia-appd ($VERSION)"
