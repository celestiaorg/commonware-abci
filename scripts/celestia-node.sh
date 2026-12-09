#!/usr/bin/env bash
# Run celestia-node (bridge + light node) against an APP=celestia abci-simplex devnet
# (scripts/devnet.sh). Needs the commonware branch of celestia-node, which verifies Commonware
# finality proofs (docs/celestia-node.md):
#   CELESTIA=/path/to/celestia scripts/celestia-node.sh start|stop|status
#
# The bridge follows node0: blocks over celestia-app's gRPC port (9090, which proxies
# celestia-core's BlockAPI to abci-simplex --grpc on 9098) and Commonware proofs from 9098. The
# light node syncs headers from the bridge over libp2p, verifies them with the proofs and samples
# the data squares.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
CELESTIA=${CELESTIA:-$ROOT/build/celestia}
DEVNET=${DEVNET:-$ROOT/.devnet}
DA=${DA:-$DEVNET/da}
CHAIN_ID=${CHAIN_ID:-simplex-devnet-1}
CORE_GRPC=${CORE_GRPC:-127.0.0.1:9090}
LIGHT_API=${LIGHT_API:-127.0.0.1:9098}
CHAIN_RPC=${CHAIN_RPC:-http://127.0.0.1:26657}
BRIDGE_P2P=${BRIDGE_P2P:-2121}
LIGHT_P2P=${LIGHT_P2P:-2122}
BRIDGE_RPC=${BRIDGE_RPC:-26800}
LIGHT_RPC=${LIGHT_RPC:-26801}

genesis_hash() {
  curl -sf "$CHAIN_RPC/block?height=1" | python3 -c 'import sys,json; print(json.load(sys.stdin)["result"]["block_id"]["hash"])'
}

# Listen on LISTEN_IP (localhost by default) on our own port, over TCP, QUIC and WebTransport
# (what browser nodes such as Lumina dial), and announce it (localhost is not announced by default).
LISTEN_IP=${LISTEN_IP:-127.0.0.1}
set_p2p_port() {
  local a="/ip4/$LISTEN_IP"
  sed -i "s|^  ListenAddresses = .*|  ListenAddresses = [\"$a/tcp/$2\", \"$a/udp/$2/quic-v1\", \"$a/udp/$2/quic-v1/webtransport\"]|; s|^  NoAnnounceAddresses = .*|  NoAnnounceAddresses = []|" "$1/config.toml"
}

rpc() { # rpc PORT METHOD [PARAMS_JSON]
  curl -sf -X POST -H 'Content-Type: application/json' "http://127.0.0.1:$1" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":${3:-[]}}"
}

start() {
  mkdir -p "$DA"
  local hash
  hash=$(genesis_hash)
  export CELESTIA_CUSTOM="$CHAIN_ID:$hash"
  if [ ! -d "$DA/bridge" ]; then
    "$CELESTIA" bridge init --node.store "$DA/bridge" --keyring.backend test >"$DA/bridge-init.log" 2>&1
    set_p2p_port "$DA/bridge" "$BRIDGE_P2P"
  fi
  "$CELESTIA" bridge start --node.store "$DA/bridge" --keyring.backend test \
    --core.ip "${CORE_GRPC%:*}" --core.port "${CORE_GRPC#*:}" --core.commonware "$LIGHT_API" \
    --rpc.port "$BRIDGE_RPC" --rpc.skip-auth >>"$DA/bridge.log" 2>&1 &
  echo $! >"$DA/bridge.pid"
  local addr="" i
  for i in $(seq 1 60); do
    addr=$(rpc "$BRIDGE_RPC" p2p.Info 2>/dev/null | python3 -c '
import sys, json
r = json.load(sys.stdin)["result"]
a = [x for x in r["Addrs"] if x.startswith("/ip4/127.0.0.1/tcp/")]
print(a[0] + "/p2p/" + r["ID"] if a else "")' 2>/dev/null || true)
    [ -n "$addr" ] && break
    sleep 1
  done
  [ -n "$addr" ] || { echo "bridge did not start (see $DA/bridge.log)"; exit 1; }
  echo "bridge: $addr rpc=http://127.0.0.1:$BRIDGE_RPC"
  export CELESTIA_CUSTOM="$CHAIN_ID:$hash:$addr"
  if [ ! -d "$DA/light" ]; then
    "$CELESTIA" light init --node.store "$DA/light" --keyring.backend test >"$DA/light-init.log" 2>&1
    set_p2p_port "$DA/light" "$LIGHT_P2P"
  fi
  "$CELESTIA" light start --node.store "$DA/light" --keyring.backend test \
    --rpc.port "$LIGHT_RPC" --rpc.skip-auth >>"$DA/light.log" 2>&1 &
  echo $! >"$DA/light.pid"
  echo "light:  rpc=http://127.0.0.1:$LIGHT_RPC"
}

stop() {
  for n in light bridge; do
    if [ -f "$DA/$n.pid" ]; then
      kill "$(cat "$DA/$n.pid")" 2>/dev/null || true
      rm -f "$DA/$n.pid"
    fi
  done
}

status() {
  for n in bridge:$BRIDGE_RPC light:$LIGHT_RPC; do
    local name=${n%:*} port=${n#*:}
    local head das
    head=$(rpc "$port" header.LocalHead 2>/dev/null | python3 -c 'import sys,json; print(json.load(sys.stdin)["result"]["header"]["height"])' 2>/dev/null || echo down)
    das=$(rpc "$port" das.SamplingStats 2>/dev/null | python3 -c 'import sys,json; r=json.load(sys.stdin)["result"]; print("sampled", r["head_of_sampled_chain"], "of", r["network_head_height"])' 2>/dev/null || echo "-")
    echo "$name: head $head, DAS $das"
  done
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  *) echo "usage: $0 start|stop|status" >&2; exit 2 ;;
esac
