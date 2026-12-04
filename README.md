# commonware-abci

Run a Cosmos SDK chain (or any ABCI application) on [Commonware](https://github.com/commonwarexyz/monorepo) consensus instead of CometBFT.

```
 abci-simplex (Rust)                                              simd (Go)
┌──────────────────────────────────────────────────────┐        ┌──────────────────────┐
│ simplex ⇄ marshal (block broadcast, backfill, order) │  ABCI  │ Cosmos SDK app       │
│    │ propose/verify        │ finalized blocks        │ socket │ simd start           │
│    ▼                       ▼                         │◀──────▶│   --with-comet=false │
│ commonware-abci Driver: mempool · Prepare/Process ·  │        │   --address tcp://…  │
│ FinalizeBlock/Commit · CometBFT-compatible RPC       │        └──────────────────────┘
└──────────────────────────────────────────────────────┘
```

In ABCI, the **application is the server** (the SDK listens on `:26658`) and the **consensus engine is the client**. This repo is the consensus side: a generic, consensus-agnostic ABCI layer, and a simplex implementation on top of it.

## Layout

| Path | What |
|---|---|
| `abci/` (`commonware-abci`) | Generic layer, no Commonware dependency. ABCI socket client (CometBFT v0.38 wire format), genesis/key parsing, `Driver` (handshake, mempool, proposal hooks, execution), and a CometBFT-compatible JSON-RPC server. |
| `simplex/` (`abci-simplex` binary) | Commonware simplex (ed25519) + marshal wired to the `Driver`. Block type, `Application` impl, finalized-block executor, and mempool gossip. |
| `scripts/build-simd.sh` | Builds the SDK reference chain `simd` (v0.53.4) into `build/simd`. |
| `scripts/devnet.sh` | Starts and stops an N-validator devnet (`simd` + `abci-simplex` per validator). |
| `scripts/e2e.py` | End-to-end test (see below). |

## Quick start

```sh
scripts/build-simd.sh            # Go simd -> build/simd
cargo build --release            # Rust consensus -> target/release/abci-simplex
python3 scripts/e2e.py           # full test (starts and stops the devnet)

# or run it by hand
scripts/devnet.sh start          # 4 validators, RPC on :26657 :26667 :26677 :26687
scripts/devnet.sh status
build/simd tx bank send alice <addr> 100stake --chain-id simplex-devnet-1 \
  --keyring-backend test --home .devnet/val0 --node tcp://127.0.0.1:26657 --yes
build/simd q bank balances <addr> --node tcp://127.0.0.1:26677
scripts/devnet.sh stop
```

The devnet uses standard SDK tooling (`simd init`, `gentx`, `collect-gentxs`). Each Rust node reads `config/genesis.json` and `config/priv_validator_key.json` from its `simd` home. The validator's ed25519 consensus key is its simplex signing key, and the participant set is the validator set returned by `InitChain`.

## What the e2e test checks

The latest run (`python3 scripts/e2e.py`) passed every check:

- 4 validators finalize blocks, about 1 per second (`--block-time-ms`).
- A burst of 10 bank sends, all broadcast to validator 0, is committed with code 0. The txs land in blocks from **4 different proposers**, which confirms mempool gossip.
- Bob's balance matches on all 4 nodes, and the app hash is identical on all nodes at every height.
- After killing validator 3 (`simd` and `abci-simplex`), the other 3/4 keep finalizing and accept a new tx.
- After restarting validator 3, it catches up (marshal backfill, then `FinalizeBlock` replay), agrees on the app hash for the heights it re-executed, and serves the same bank state.

`simd q tx <hash>`, `simd q bank balances`, `simd tx ...` and `simd q auth account` all work against the Rust RPC.

## Adding another consensus

A consensus engine needs only three calls on `commonware_abci::Driver`:

1. `build_proposal(ctx, exclude, wait)`: as leader, get the txs for a block. Txs are reaped from the mempool and passed through `PrepareProposal`.
2. `process_proposal(ctx, txs, wait)`: as validator, ask the app whether to accept a block.
3. `finalize(block)`: execute finalized blocks in height order (`FinalizeBlock` + `Commit`). Calls are idempotent, so replays after a restart are fine.

Also start `rpc::serve(driver, cfg)`, and relay `driver.subscribe_gossip()` to peers, feeding received txs to `driver.receive_tx()`. `simplex/src` is the reference: about 600 lines, most of it wiring.

## Lessons learned (and encoded in the driver)

- **The socket protocol only flushes on `Flush`.** The Go server buffers responses, so every request must be followed by a `Flush` request.
- **Never interleave `ProcessProposal` with `FinalizeBlock`/`Commit`.** SDK optimistic execution (on by default in simapp) starts executing on `ProcessProposal` and overwrites the in-flight finalize state. The result is app-hash divergence. The driver serializes these calls with an execution lock.
- **`ProcessProposal.proposed_last_commit` must equal `FinalizeBlock.decided_last_commit`.** OE executes the block from the `ProcessProposal` request, and x/distribution reads those votes. If the two differ, nodes that used OE diverge from nodes that didn't.
- **Hold the mempool lock across `Commit` and recheck**, as CometBFT does. `Commit` resets the SDK's CheckTx state, and a `CheckTx` that slips in before the recheck sees stale sequence numbers.
- The proposer also runs `ProcessProposal` on its own block, matching CometBFT. Otherwise SDK v0.53 keeps a stale OE around and logs `OE aborted` on the next height.

## Limitations (prototype)

- **Static validator set.** `InitChain` defines the simplex participants. Later `validator_updates` from staking are logged and ignored, and all validators have equal weight (simplex has no voting power). Epoch-based reconfiguration, as in Commonware's `glue/dkg` orchestrator, would fix this.
- **Last-commit info is synthetic.** Every validator is reported as having signed (`BlockIdFlag::Commit`), so there is no downtime slashing. The real signer set is available from the simplex finalization certificate but isn't passed through to the app yet.
- **Best-effort `Prepare`/`ProcessProposal`.** They are only called when the app has committed the block's parent (the driver waits up to 500 ms). Otherwise the driver falls back to reaped txs, or accepts on consensus checks only. This is fine for the SDK's default handlers, but apps with strict `ProcessProposal` logic would want execution pipelining.
- **Blocks don't commit to the app hash.** Divergence shows up by comparing RPC output, not in consensus.
- **Partial RPC.** Only part of the CometBFT RPC is implemented: no websocket subscriptions, no proofs, and the tx/block index is in memory, so it only covers blocks executed since the process started.
- **No state sync.** A restart needs the `simd` data and consensus data to be consistent. The driver persists only the validator set (`<home>/simplex/validators.json`).
- The validator key doubles as the p2p identity. Mempool gossip is one hop (all validators are connected directly).
- **Compatibility.** Tested with Cosmos SDK **v0.53.4** (CometBFT v0.38 ABCI). SDK v0.55 uses CometBFT v0.40, whose ABCI is a wire-compatible superset; that combination is untested.
