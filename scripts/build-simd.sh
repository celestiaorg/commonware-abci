#!/usr/bin/env bash
# Build the Cosmos SDK reference chain `simd`.
#   scripts/build-simd.sh                 -> build/simd        (v0.53.4, CometBFT v0.38 ABCI)
#   SDK_VERSION=v0.55.1 scripts/build-simd.sh -> build/simd-v0.55.1 (CometBFT v0.40 ABCI)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SDK_VERSION=${SDK_VERSION:-v0.53.4}
SRC=${SRC:-$ROOT/build/cosmos-sdk-$SDK_VERSION}
if [ "$SDK_VERSION" = "v0.53.4" ]; then OUT=${OUT:-$ROOT/build/simd}; else OUT=${OUT:-$ROOT/build/simd-$SDK_VERSION}; fi

mkdir -p "$ROOT/build"
if [ ! -d "$SRC" ]; then
  git clone --depth 1 -b "$SDK_VERSION" https://github.com/cosmos/cosmos-sdk "$SRC"
fi
cd "$SRC/simapp"
# sonic < 1.14 does not compile with Go >= 1.25 (v0.53.x pins 1.13)
if grep -q "bytedance/sonic v1.1[0-3]\." go.mod; then
  go get github.com/bytedance/sonic@v1.14.1 >/dev/null
fi
go build -o "$OUT" ./simd
echo "built $OUT"
