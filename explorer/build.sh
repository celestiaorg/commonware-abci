#!/usr/bin/env bash
# Build the explorer into explorer/dist: the Lumina wasm node from the commonware branch of the
# Lumina fork (LUMINA_SRC, default ../lumina-commonware next to this repo), bundled with the page.
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$(cd .. && pwd)
LUMINA_SRC=${LUMINA_SRC:-$ROOT/../lumina-commonware}
if [ ! -d "$LUMINA_SRC/node-wasm" ]; then
  echo "Lumina sources not found at $LUMINA_SRC:" >&2
  echo "  git clone -b commonware https://github.com/Ferret-san/lumina $LUMINA_SRC" >&2
  exit 1
fi
command -v wasm-pack >/dev/null || { echo "wasm-pack missing: cargo install wasm-pack --locked" >&2; exit 1; }
(cd "$LUMINA_SRC" && wasm-pack build --release node-wasm)
rm -rf lumina && mkdir -p lumina
cp -r "$LUMINA_SRC/node-wasm/pkg" lumina/pkg
mkdir -p lumina/js && cp "$LUMINA_SRC"/node-wasm/js/{index.js,worker.js} lumina/js/
cat >lumina/js/package.json <<'EOF'
{ "name": "lumina-node", "type": "module", "main": "index.js", "version": "0.0.0-commonware",
  "dependencies": { "lumina-node-wasm": "file:../pkg" } }
EOF
npm install --no-audit --no-fund
npx webpack --mode production
cp src/index.html src/style.css dist/
[ -f dist/config.json ] || cp config.local.json dist/config.json
echo "built explorer/dist"
