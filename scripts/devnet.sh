#!/usr/bin/env bash
# Spin up an N-validator Cosmos SDK devnet whose consensus is Commonware simplex.
#
# For every validator i this starts two processes:
#   simd start --with-comet=false     (Go state machine, ABCI server on 127.0.0.1:26658+10i)
#   abci-simplex                      (Rust consensus, P2P 127.0.0.1:3000+i, RPC 127.0.0.1:26657+10i)
#
# Usage: scripts/devnet.sh start|stop|status|logs [N]
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SIMD=${SIMD:-$ROOT/build/simd}
NODE=${NODE:-$ROOT/target/release/abci-simplex}
N=${N:-4}
CHAIN_ID=${CHAIN_ID:-simplex-devnet-1}
DEVNET=${DEVNET:-$ROOT/.devnet}
BLOCK_TIME_MS=${BLOCK_TIME_MS:-1000}
KR="--keyring-backend test"

abci_port() { echo $((26658 + 10 * $1)); }
rpc_port() { echo $((26657 + 10 * $1)); }
p2p_port() { echo $((3000 + $1)); }

init() {
  rm -rf "$DEVNET"
  mkdir -p "$DEVNET"
  for i in $(seq 0 $((N - 1))); do
    home="$DEVNET/val$i"
    "$SIMD" init "val$i" --chain-id "$CHAIN_ID" --home "$home" >/dev/null 2>&1
    "$SIMD" keys add "val$i" $KR --home "$home" --output json >"$home/key.json" 2>&1
    # Only the ABCI server runs: no gRPC/REST servers (they would need distinct ports).
    sed -i '/^\[grpc\]/,/^\[/ s/^enable = true/enable = false/' "$home/config/app.toml"
    sed -i '/^\[api\]/,/^\[/ s/^enable = true/enable = false/' "$home/config/app.toml"
  done
  # A funded user account, kept in val0's keyring.
  "$SIMD" keys add alice $KR --home "$DEVNET/val0" --output json >"$DEVNET/alice.json" 2>&1
  "$SIMD" keys add bob $KR --home "$DEVNET/val0" --output json >"$DEVNET/bob.json" 2>&1

  g0="$DEVNET/val0"
  for i in $(seq 0 $((N - 1))); do
    addr=$("$SIMD" keys show "val$i" -a $KR --home "$DEVNET/val$i")
    "$SIMD" genesis add-genesis-account "$addr" 1000000000000stake --home "$g0" >/dev/null
  done
  for who in alice bob; do
    addr=$("$SIMD" keys show "$who" -a $KR --home "$g0")
    "$SIMD" genesis add-genesis-account "$addr" 1000000000stake --home "$g0" >/dev/null
  done
  mkdir -p "$g0/config/gentx"
  for i in $(seq 0 $((N - 1))); do
    home="$DEVNET/val$i"
    [ "$i" -ne 0 ] && cp "$g0/config/genesis.json" "$home/config/genesis.json"
    "$SIMD" genesis gentx "val$i" 100000000stake --chain-id "$CHAIN_ID" $KR --home "$home" \
      --output-document "$g0/config/gentx/val$i.json" >/dev/null 2>&1
  done
  "$SIMD" genesis collect-gentxs --home "$g0" >/dev/null 2>&1
  "$SIMD" genesis validate-genesis --home "$g0" >/dev/null
  for i in $(seq 1 $((N - 1))); do
    cp "$g0/config/genesis.json" "$DEVNET/val$i/config/genesis.json"
  done
  echo "initialized $N validators for $CHAIN_ID in $DEVNET"
}

start_node() {
  i=$1
  home="$DEVNET/val$i"
  "$SIMD" start --home "$home" --with-comet=false --transport socket \
    --address "tcp://127.0.0.1:$(abci_port "$i")" >>"$home/simd.log" 2>&1 &
  echo $! >"$home/simd.pid"
  boot=""
  if [ "$i" -ne 0 ]; then
    boot="--bootstrappers $("$NODE" --home "$DEVNET/val0" --show-key)@127.0.0.1:$(p2p_port 0)"
  fi
  # shellcheck disable=SC2086
  "$NODE" --home "$home" --abci "tcp://127.0.0.1:$(abci_port "$i")" \
    --p2p "127.0.0.1:$(p2p_port "$i")" --rpc "127.0.0.1:$(rpc_port "$i")" \
    --moniker "val$i" --block-time-ms "$BLOCK_TIME_MS" $boot >>"$home/node.log" 2>&1 &
  echo $! >"$home/node.pid"
  echo "val$i: abci=$(abci_port "$i") rpc=http://127.0.0.1:$(rpc_port "$i") p2p=$(p2p_port "$i")"
}

stop_node() {
  i=$1
  for p in node simd; do
    f="$DEVNET/val$i/$p.pid"
    if [ -f "$f" ]; then
      kill "$(cat "$f")" 2>/dev/null || true
      rm -f "$f"
    fi
  done
}

case "${1:-start}" in
  init) init ;;
  start)
    [ -x "$SIMD" ] || { echo "missing $SIMD (run scripts/build-simd.sh)"; exit 1; }
    [ -x "$NODE" ] || { echo "missing $NODE (run cargo build --release)"; exit 1; }
    init
    for i in $(seq 0 $((N - 1))); do start_node "$i"; done
    ;;
  start-node) start_node "$2" ;;
  stop-node) stop_node "$2" ;;
  stop) for i in $(seq 0 $((N - 1))); do stop_node "$i"; done ;;
  status)
    for i in $(seq 0 $((N - 1))); do
      s=$(curl -s "http://127.0.0.1:$(rpc_port "$i")/status" || true)
      echo "val$i: $(echo "$s" | python3 -c 'import sys,json
try:
  r=json.load(sys.stdin)["result"]["sync_info"]; print("height", r["latest_block_height"], "app_hash", r["latest_app_hash"])
except Exception: print("down")')"
    done
    ;;
  logs) tail -n 50 "$DEVNET/val${2:-0}/node.log" ;;
  *) echo "usage: $0 start|stop|status|logs [i]|start-node i|stop-node i"; exit 1 ;;
esac
