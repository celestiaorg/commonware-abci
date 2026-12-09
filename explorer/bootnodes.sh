#!/usr/bin/env bash
# Write the bridge's browser-dialable addresses (WebTransport, with its current certhashes, which
# rotate) to $1 as {"bootnodes": [...]}. Run periodically next to the explorer.
set -euo pipefail
OUT=${1:?usage: bootnodes.sh OUT_FILE}
BRIDGE_RPC=${BRIDGE_RPC:-http://127.0.0.1:26800}
PUBLIC_IP=${PUBLIC_IP:-}
curl -sf -X POST -H 'Content-Type: application/json' "$BRIDGE_RPC" \
  -d '{"jsonrpc":"2.0","id":1,"method":"p2p.Info","params":[]}' | PUBLIC_IP="$PUBLIC_IP" python3 -c '
import json, os, sys
r = json.load(sys.stdin)["result"]
ip = os.environ.get("PUBLIC_IP")
addrs = [a for a in r["Addrs"] if "/webtransport/" in a and (not ip or a.startswith(f"/ip4/{ip}/"))]
print(json.dumps({"bootnodes": [a + "/p2p/" + r["ID"] for a in addrs]}))' >"$OUT.tmp"
mv "$OUT.tmp" "$OUT"
