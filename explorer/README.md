# Explorer: data availability sampling in the browser

A single-page explorer for a celestia-app chain running on `abci-simplex`. It shows blocks as they
are finalized, and runs a **Lumina light node inside the page** (wasm) that:

1. connects to a celestia-node bridge over WebTransport,
2. verifies every header's Commonware finalization certificate (more than 2/3 of the epoch's
   stake) before accepting it, and
3. samples each block's extended data square: it picks random shares, fetches them from the
   bridge and checks each against the block's data root with an NMT proof.

> **Experimental and unaudited.** For test networks only.

## What the page shows

| Section | Contents |
|---|---|
| Map | Validators by location (from `config.json`), the bridge, and the current proposer highlighted on each block. |
| Chain | Height, epoch · view, block time, how long a block took to reach the browser, validator count and power, last proposer. |
| Your light node | Peers, verified head, blocks sampled, samples OK / failed, average sampling time, peer id. |
| Sampling (large square) | The block being sampled, cell by cell: the 2k × 2k extended square with the original k × k data (top-left, brighter) and its erasure-coded extension. Requested cells fade to purple, verified ones to green, failures to red. A table lists every sampled share as (row, col), its quadrant, result and time. |
| Recent blocks | The last 40 sampled squares as small tiles. Click one to pin it in the large view; click again to follow the chain. |
| Timeline | Blocks with proposer, txs, square size, data root, latency and the light node's verdict. |

The coordinates are the real ones: Lumina's `SamplingStarted` event lists the (row, col) of every
share it will sample, and each `ShareSamplingResult` reports one. The large view steps through
blocks in height order; after a slow block it fast-forwards through the ones that finished
meanwhile.

## Build

Needs Rust with the `wasm32-unknown-unknown` target, `wasm-pack` (`cargo install wasm-pack
--locked`), Node.js and npm, and the `commonware` branch of the Lumina fork next to this repo:

```sh
git clone -b commonware https://github.com/Ferret-san/lumina ../lumina-commonware
explorer/build.sh        # LUMINA_SRC=... to use another checkout; output in explorer/dist
```

`build.sh` builds `lumina-node-wasm`, bundles it with the page (webpack) and copies
`config.local.json` to `dist/config.json` if none exists.

## Run against a local devnet

```sh
scripts/build-celestia-app.sh && cargo build --release
APP=celestia scripts/devnet.sh start
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh start   # bridge, WebTransport on :2121
explorer/bootnodes.sh .devnet/bootnodes.json        # rerun when the bridge restarts or every ~10 min
caddy run --config explorer/Caddyfile.local          # http://localhost:8088
```

The bridge's WebTransport certificate hashes rotate, so the browser can only dial addresses that
are current: `bootnodes.sh` asks the bridge (`p2p.Info` on its RPC) for its WebTransport
addresses and writes `{"bootnodes": [...]}`. Run it on a timer next to any long-lived explorer
(the Vultr deploy does so every minute).

Browsers only allow WebTransport from secure contexts: `localhost` works over plain HTTP; any other
host needs HTTPS (the deploy uses Caddy with a free `<ip>.sslip.io` hostname).

Blocks of an idle chain are empty 2×2 squares. To see real squares, submit blobs, e.g. with
`scripts/deploy/blobgen.py` (random PayForBlobs every few seconds).

## `config.json`

```json
{
  "chain_id": "simplex-devnet-1",            // Lumina's custom network id
  "rpc": "/rpc",                              // node RPC (proxied, same origin)
  "bootnodes_url": "/bootnodes.json",         // written by bootnodes.sh
  "validators": [{"address": "…", "moniker": "node0", "city": "New Jersey", "location": [40.73, -74.17]}],
  "bridges": [{"name": "bridge", "city": "New Jersey", "location": [40.73, -74.17]}]
}
```

`validators[].address` is the validator address (upper-case hex) the RPC reports as proposer, so
the map lights up who proposed each block. Validators missing from the list still appear, without
a location.

## Files

| File | What |
|---|---|
| `src/index.html`, `src/style.css`, `src/main.js` | The page: RPC polling and websocket, map (Leaflet), light node events, square rendering. |
| `build.sh`, `webpack.config.js`, `package.json` | Build (Lumina wasm + bundle). |
| `bootnodes.sh` | Writes the bridge's current WebTransport addresses for the page. |
| `config.local.json`, `Caddyfile.local` | Local setup (port 8088, RPC proxied to node0). |

## Notes

- The page's light node uses in-memory storage, and starts from the bridge's head each time.
- One bridge serves every visitor. If sampling feels slow, check the bridge's shrex rate and
  resource limits (`CELESTIA_SHREX_DISABLE_RATE_LIMITING=1`, `CELESTIA_SHREX_DISABLE_RESOURCE_LIMITS=1`
  lift them; fine for a demo, not for a public network).
- The Lumina fork uses 5 s (instead of 1 s) to open a stream in wasm: over WebTransport, opening a
  stream often takes longer than a second, and giving up early made sampling retry and stall.
