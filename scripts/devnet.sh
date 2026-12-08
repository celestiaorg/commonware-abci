#!/usr/bin/env bash
# Spin up a Cosmos SDK devnet whose consensus is Commonware simplex (or Multimmit with
# ENGINE=multimmit; Multimmit needs n >= 5f + 1, e.g. N=6 F=0). The app is simd, or
# celestia-app with APP=celestia.
#
# Nodes 0..N-1 are genesis validators (stake from STAKES), nodes N..N+F-1 are genesis full nodes
# (observers). For every node i this starts two processes:
#   simd start --with-comet=false     (Go state machine, ABCI server on 127.0.0.1:26658+10i)
#   abci-simplex start                (Rust consensus, P2P 127.0.0.1:3000+i, RPC 127.0.0.1:26657+10i)
#
# Every node has two keys: config/priv_validator_key.json (consensus key: signs votes, is the
# SDK validator key) and config/node_key.json (p2p identity). Consensus parameters live in the
# "simplex" section of genesis.json (epoch length, block time, observers, genesis node keys).
#
# Usage: scripts/devnet.sh start|stop|status|logs [i]|init
#                          start-node i [extra abci-simplex args]|stop-node i|add-node i
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
# APP=celestia runs celestia-app (scripts/build-celestia-app.sh) instead of simd.
APP=${APP:-simd}
if [ "$APP" = celestia ]; then
  SIMD=${SIMD:-$ROOT/build/celestia-appd}
  DENOM=${DENOM:-utia}
  APP_START_FLAGS=${APP_START_FLAGS:---force-no-bbr}
  GENTX_FLAGS=${GENTX_FLAGS:---fees 1000utia}
fi
SIMD=${SIMD:-$ROOT/build/simd}
ENGINE=${ENGINE:-simplex}             # simplex | multimmit
if [ "$ENGINE" = multimmit ]; then
  NODE=${NODE:-$ROOT/multimmit/target/release/abci-multimmit}
else
  NODE=${NODE:-$ROOT/target/release/abci-simplex}
fi
N=${N:-4}
F=${F:-1}
STAKES=${STAKES:-300,300,100,100}   # voting power per genesis validator (x 10^6 $DENOM)
DENOM=${DENOM:-stake}               # bond denom of the app (utia for celestia-appd)
GENTX_FLAGS=${GENTX_FLAGS:-}          # extra gentx flags (e.g. --fees 1000utia when the app enforces a min gas price)
APP_START_FLAGS=${APP_START_FLAGS:-}  # extra flags for "$SIMD start" (e.g. --force-no-bbr for celestia-appd)
CHAIN_ID=${CHAIN_ID:-simplex-devnet-1}
DEVNET=${DEVNET:-$ROOT/.devnet}
BLOCK_TIME_MS=${BLOCK_TIME_MS:-1000}
EPOCH_LENGTH=${EPOCH_LENGTH:-20}
KR="--keyring-backend test"
TOTAL=$((N + F))

abci_port() { echo $((26658 + 10 * $1)); }
rpc_port() { echo $((26657 + 10 * $1)); }
p2p_port() { echo $((3000 + $1)); }
# celestia-app only: the app's gRPC server, and the node's BlockAPI that the app proxies to.
app_grpc_port() { echo $((9090 + 10 * $1)); }
block_api_port() { echo $((9098 + 10 * $1)); }

# Create a node home (keys + app config). The genesis file is copied in later.
make_home() {
  local i=$1 home="$DEVNET/val$1"
  "$SIMD" init "node$i" --chain-id "$CHAIN_ID" --home "$home" >/dev/null 2>&1
  "$SIMD" keys add "val$i" $KR --home "$home" --output json >"$home/key.json" 2>&1
  # Only the ABCI server runs: no gRPC/REST servers (they would need distinct ports).
  sed -i '/^\[grpc\]/,/^\[/ s/^enable = true/enable = false/' "$home/config/app.toml"
  sed -i '/^\[api\]/,/^\[/ s/^enable = true/enable = false/' "$home/config/app.toml"
  # State-sync snapshots at epoch boundaries (certified by transition certificates).
  sed -i "s/^snapshot-interval = .*/snapshot-interval = $EPOCH_LENGTH/" "$home/config/app.toml"
  sed -i "s/^snapshot-keep-recent = .*/snapshot-keep-recent = 2/" "$home/config/app.toml"
  if [ "$APP" = celestia ] && [ "$ENGINE" = simplex ]; then
    # celestia-node bridges connect to the app's gRPC port, which proxies celestia-core's
    # BlockAPI to rpc.grpc_laddr: abci-simplex serves it there (--grpc).
    sed -i '/^\[grpc\]/,/^\[/ s/^enable = false/enable = true/' "$home/config/app.toml"
    sed -i "/^\[grpc\]/,/^\[/ s|^address = .*|address = \"127.0.0.1:$(app_grpc_port "$i")\"|" "$home/config/app.toml"
    sed -i "s|^grpc_laddr = .*|grpc_laddr = \"tcp://127.0.0.1:$(block_api_port "$i")\"|" "$home/config/config.toml"
  fi
}

init() {
  rm -rf "$DEVNET"
  mkdir -p "$DEVNET"
  IFS=, read -r -a stakes <<<"$STAKES"
  for i in $(seq 0 $((TOTAL - 1))); do make_home "$i"; done
  # Funded user accounts, kept in val0's keyring.
  "$SIMD" keys add alice $KR --home "$DEVNET/val0" --output json >"$DEVNET/alice.json" 2>&1
  "$SIMD" keys add bob $KR --home "$DEVNET/val0" --output json >"$DEVNET/bob.json" 2>&1

  g0="$DEVNET/val0"
  for i in $(seq 0 $((TOTAL - 1))); do
    addr=$("$SIMD" keys show "val$i" -a $KR --home "$DEVNET/val$i")
    "$SIMD" genesis add-genesis-account "$addr" 1000000000000$DENOM --home "$g0" >/dev/null
  done
  for who in alice bob; do
    addr=$("$SIMD" keys show "$who" -a $KR --home "$g0")
    "$SIMD" genesis add-genesis-account "$addr" 1000000000$DENOM --home "$g0" >/dev/null
  done
  mkdir -p "$g0/config/gentx"
  for i in $(seq 0 $((N - 1))); do
    home="$DEVNET/val$i"
    [ "$i" -ne 0 ] && cp "$g0/config/genesis.json" "$home/config/genesis.json"
    "$SIMD" genesis gentx "val$i" "${stakes[$i]:-100}000000$DENOM" --chain-id "$CHAIN_ID" $KR $GENTX_FLAGS \
      --home "$home" --output-document "$g0/config/gentx/val$i.json" >/dev/null 2>&1
  done
  "$SIMD" genesis collect-gentxs --home "$g0" >/dev/null 2>&1

  # Consensus parameters (ignored by the SDK, read by abci-simplex).
  node_keys="{}"
  for i in $(seq 0 $((N - 1))); do
    node_keys=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); d[sys.argv[2]]=sys.argv[3]; print(json.dumps(d))' \
      "$node_keys" "$("$NODE" show-validator-key --home "$DEVNET/val$i")" "$("$NODE" show-node-key --home "$DEVNET/val$i")")
  done
  observers="[]"
  for i in $(seq "$N" $((TOTAL - 1))); do
    observers=$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); d.append(sys.argv[2]); print(json.dumps(d))' \
      "$observers" "$("$NODE" show-node-key --home "$DEVNET/val$i")")
  done
  python3 - "$g0/config/genesis.json" "$EPOCH_LENGTH" "$BLOCK_TIME_MS" "$node_keys" "$observers" <<'EOF'
import json, sys
path, epoch, block_time, node_keys, observers = sys.argv[1:]
g = json.load(open(path))
g["simplex"] = {
    "epoch_length": int(epoch),
    "block_time_ms": int(block_time),
    "node_keys": json.loads(node_keys),
    "observers": json.loads(observers),
}
json.dump(g, open(path, "w"), indent=2)
EOF
  "$SIMD" genesis validate-genesis --home "$g0" >/dev/null
  for i in $(seq 1 $((TOTAL - 1))); do
    cp "$g0/config/genesis.json" "$DEVNET/val$i/config/genesis.json"
  done
  echo "initialized $N validators (power $STAKES) + $F full nodes for $CHAIN_ID in $DEVNET"
}

# A node joining later (not in genesis): fresh keys, the chain's genesis file.
add_node() {
  local i=$1
  rm -rf "$DEVNET/val$i"
  make_home "$i"
  cp "$DEVNET/val0/config/genesis.json" "$DEVNET/val$i/config/genesis.json"
  addr=$("$SIMD" keys show "val$i" -a $KR --home "$DEVNET/val$i")
  echo "added node$i account=$addr node_key=$("$NODE" show-node-key --home "$DEVNET/val$i")"
}

# Each process runs in its own systemd scope with a hard memory cap, so a runaway
# node is OOM-killed alone instead of taking down the desktop session (and
# whatever app launched the devnet). Override with NODE_MEM_MAX / SIMD_MEM_MAX,
# or set MEM_CAP=0 to disable.
NODE_MEM_MAX=${NODE_MEM_MAX:-3G}
SIMD_MEM_MAX=${SIMD_MEM_MAX:-3G}
capped() {
  local max=$1
  shift
  if [ "${MEM_CAP:-1}" != "0" ] && command -v systemd-run >/dev/null 2>&1; then
    exec systemd-run --user --scope --quiet -p MemoryMax="$max" -p MemorySwapMax=0 "$@"
  else
    exec "$@"
  fi
}

start_node() {
  local i=$1
  shift
  home="$DEVNET/val$i"
  capped "$SIMD_MEM_MAX" "$SIMD" start --home "$home" --with-comet=false --transport socket \
    --address "tcp://127.0.0.1:$(abci_port "$i")" $APP_START_FLAGS >>"$home/simd.log" 2>&1 &
  echo $! >"$home/simd.pid"
  extra=("$@")
  if [ "$APP" = celestia ] && [ "$ENGINE" = simplex ]; then
    extra+=(--grpc "127.0.0.1:$(block_api_port "$i")")
  fi
  if [ "$i" -ne 0 ]; then
    extra+=(--bootstrappers "$("$NODE" show-node-key --home "$DEVNET/val0")@127.0.0.1:$(p2p_port 0)")
  fi
  capped "$NODE_MEM_MAX" "$NODE" start --home "$home" --abci "tcp://127.0.0.1:$(abci_port "$i")" \
    --p2p "127.0.0.1:$(p2p_port "$i")" --rpc "127.0.0.1:$(rpc_port "$i")" \
    --moniker "node$i" "${extra[@]}" >>"$home/node.log" 2>&1 &
  echo $! >"$home/node.pid"
  echo "node$i: abci=$(abci_port "$i") rpc=http://127.0.0.1:$(rpc_port "$i") p2p=$(p2p_port "$i")"
}

stop_node() {
  local i=$1
  for p in node simd; do
    f="$DEVNET/val$i/$p.pid"
    if [ -f "$f" ]; then
      pid=$(cat "$f")
      kill "$pid" 2>/dev/null || true
      for _ in $(seq 1 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
      rm -f "$f"
    fi
  done
}

all_nodes() { ls -d "$DEVNET"/val* 2>/dev/null | sed 's/.*val//' | sort -n; }

case "${1:-start}" in
  init) init ;;
  start)
    [ -x "$SIMD" ] || { echo "missing $SIMD (run scripts/build-simd.sh)"; exit 1; }
    [ -x "$NODE" ] || { echo "missing $NODE (run cargo build --release)"; exit 1; }
    init
    for i in $(seq 0 $((TOTAL - 1))); do start_node "$i"; done
    ;;
  add-node) add_node "$2" ;;
  start-node) i=$2; shift 2; start_node "$i" "$@" ;;
  stop-node) stop_node "$2" ;;
  stop) for i in $(all_nodes); do stop_node "$i"; done ;;
  status)
    for i in $(all_nodes); do
      s=$(curl -s "http://127.0.0.1:$(rpc_port "$i")/status" || true)
      echo "node$i: $(echo "$s" | python3 -c 'import sys,json
try:
  r=json.load(sys.stdin)["result"]["sync_info"]; print("height", r["latest_block_height"], "app_hash", r["latest_app_hash"])
except Exception: print("down")')"
    done
    ;;
  logs) tail -n 50 "$DEVNET/val${2:-0}/node.log" ;;
  *) echo "usage: $0 start|stop|status|logs [i]|start-node i [args]|stop-node i|add-node i|init"; exit 1 ;;
esac
