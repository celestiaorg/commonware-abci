#!/usr/bin/env bash
# Build the Cosmos SDK `simd` reference chain (v0.53.x, CometBFT v0.38 ABCI) into ./build/simd.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SDK_VERSION=${SDK_VERSION:-v0.53.4}
SRC=${SRC:-$ROOT/build/cosmos-sdk-$SDK_VERSION}

mkdir -p "$ROOT/build"
if [ ! -d "$SRC" ]; then
  git clone --depth 1 -b "$SDK_VERSION" https://github.com/cosmos/cosmos-sdk "$SRC"
fi
cd "$SRC/simapp"
# sonic < 1.14 does not compile with Go >= 1.25
go get github.com/bytedance/sonic@v1.14.1 >/dev/null 2>&1 || true
go build -o "$ROOT/build/simd" ./simd
"$ROOT/build/simd" version
