# commonware-abci

Run a Cosmos SDK chain (or any ABCI application) on [Commonware](https://github.com/commonwarexyz/monorepo) consensus instead of CometBFT.

```
 abci-simplex (Rust)                                                simd (Go)
┌────────────────────────────────────────────────────────┐        ┌──────────────────────┐
│ orchestrator: one simplex engine per epoch              │        │                      │
│ marshal: block broadcast, backfill, ordered delivery    │  ABCI  │ Cosmos SDK app       │
│ App: propose (PrepareProposal + attestation) / verify   │ socket │ simd start           │
│ Finalizer: ProcessProposal → FinalizeBlock → Commit ───────────▶│   --with-comet=false │
│ commonware-abci Driver: mempool · redb index · RPC/ws   │        │   --address tcp://…  │
└────────────────────────────────────────────────────────┘        └──────────────────────┘
```

In ABCI, the **application is the server** (the SDK listens on `:26658`) and the **consensus engine is the client**. This repo is the consensus side: a consensus-agnostic ABCI layer, and a simplex implementation built on it.

## Layout

| Path | What |
|---|---|
| `abci/` (`commonware-abci`) | Generic layer with no Commonware dependency. It provides: <br>• the ABCI socket client (CometBFT v0.38 wire format, which v0.40 keeps compatible)<br>• genesis and key parsing<br>• `Driver`: handshake, mempool, `PrepareProposal` and execution, validator-set history<br>• a persistent redb index with a CometBFT event-query engine<br>• a CometBFT-compatible RPC over HTTP and websocket |
| `simplex/` (`abci-simplex` binary) | Commonware simplex (ed25519) plus marshal, wired to the `Driver`. Contains the block format with attestations, the epoch orchestrator (dynamic validator sets, observers), the finalizer and tx gossip. |
| `scripts/build-simd.sh` | Builds the SDK reference chain `simd`. Defaults to v0.53.4; set `SDK_VERSION=v0.55.1` for the newer one. |
| `scripts/devnet.sh` | Starts and stops N validators plus F full nodes (`simd` + `abci-simplex` each). |
| `scripts/e2e.py` | End-to-end test (see below). |

## Quick start

```sh
scripts/build-simd.sh                 # Go simd -> build/simd
cargo build --release                 # Rust consensus -> target/release/abci-simplex
python3 scripts/e2e.py                # full test (starts/stops the devnet)
SIMD=build/simd-v0.55.1 python3 scripts/e2e.py   # same against SDK v0.55

scripts/devnet.sh start               # 4 validators + 1 full node, RPC on :26657 … :26697
build/simd tx bank send alice <addr> 100stake --chain-id simplex-devnet-1 \
  --keyring-backend test --home .devnet/val0 --node tcp://127.0.0.1:26657 --yes
build/simd q txs --query "transfer.recipient='<addr>'" --node tcp://127.0.0.1:26677
scripts/devnet.sh stop
```

## Design

### Execution model: order first, execute after finality
Simplex finalizes blocks of opaque txs. Marshal delivers them in height order to the finalizer, which executes them with `FinalizeBlock` + `Commit` and acknowledges each one only after the commit.

- **`ProcessProposal` runs at execution time.** At that point the app is exactly at the parent, so every honest node reaches the same verdict. A rejected block is executed with no txs. Votes therefore never depend on local timing.
- **`PrepareProposal` runs when the proposer's app is at the parent.** It only shapes the proposer's own block, so it doesn't affect safety.

### Attestations: app-hash commitment and real `LastCommit`
A block can't commit to the state it produces. Instead, each proposer embeds an attestation for the most recent block it has executed: that block's **finalization certificate** plus the **app hash** it produced. This is the same idea as CometBFT's `LastCommit` + `AppHash` header fields.

- **Before voting**, validators wait until they have executed the attested height themselves. They then check the certificate (block digest, epoch, signatures) and compare the app hash with their own. A diverged proposer can't get a block notarized, and a diverged validator stops voting.
- **After finalization**, a node whose own app hash disagrees with an attested one has diverged from the chain that 2f+1 validators agreed on, and **halts**.
- **The certificate's signers become `decided_last_commit`**: each epoch participant is marked `Commit` or `Absent` with its power. This is identical on every node because it's part of the block. x/distribution rewards and x/slashing liveness tracking see real data.

### Dynamic validator sets: epochs
Heights are split into fixed-length epochs (`--epoch-length`, which must match on every node).

- **Who validates in epoch e+1:** the participants are the app's validator set **after executing the last block of epoch e**. This comes from `Driver::validators_at`, which is persisted atomically with each block. So `x/staking` changes from `create-validator`, unbonding or jailing take effect at the next boundary.
- **Engine per epoch:** an orchestrator, modeled on Commonware's `glue` orchestrator, runs one simplex engine per epoch on per-epoch p2p sub-channels. It hands over at the boundary, and nodes that are lagging fetch the boundary finalization when peers' traffic shows they're behind.
- **Full nodes:** a node outside the set runs a verifier-only engine and follows the chain. It starts signing as soon as an epoch includes its key. Full nodes are allowed to connect via `--observers`, which tracks them as secondary peers.

### Persistence and recovery
- **Index written before `Commit`:** the block, tx and event index plus the validator-set history live in redb (`<data-dir>/index.redb`). Each record is written before `Commit`, so a crash between the two just re-executes the block on restart and rewrites it identically.
- **App behind consensus** (e.g. its data was restored from an older backup): the node replays the missing finalized blocks from marshal's archive before it rejoins consensus.

### RPC (CometBFT-compatible subset)
Supported methods: `health`, `status`, `net_info`, `genesis`, `abci_info`, `abci_query` (with `proofOps`), `broadcast_tx_{async,sync,commit}`, `tx`, `tx_search`, `block`, `block_search`, `block_results`, `validators`, `num_unconfirmed_txs` and `unconfirmed_txs`.

- **Transports:** JSON-RPC over HTTP POST, the URI form, or JSON-RPC over websocket at `/websocket`.
- **Subscriptions:** `subscribe`, `unsubscribe` and `unsubscribe_all` for `NewBlock`, `NewBlockHeader` and `Tx` events. Queries use CometBFT syntax: `=`, `<`, `<=`, `>`, `>=`, `CONTAINS`, `EXISTS`, joined with `AND`.

## What the e2e test checks

The test runs 4 genesis validators plus 1 full node with 20-block epochs. It passes against both **SDK v0.53.4** and **SDK v0.55.1**.

1. All 5 nodes finalize blocks; the full node follows without voting.
2. A burst of 10 txs sent to node0 is gossiped, committed with code 0, and gives the same balances on all 5 nodes.
3. Websocket `subscribe` delivers all 10 Tx events, and `simd q txs --query …` finds all 10. `block_search` and proofs also work.
4. All nodes have an identical app hash at every height, and `decided_last_commit` has the real signers (3 or 4 of 4) taken from finalization certificates.
5. **Join:** node4 runs `create-validator` and enters the next epoch as a signer. With node0 stopped, the chain only keeps going because node4 votes (5 validators need 4 votes), and node4 shows up in the commit signatures.
6. **Leave:** node3 unbonds and drops out of the set at the next boundary. With node0 and node3 both stopped, node1, node2 and node4 (3 of 4) keep finalizing.
7. **Recovery:** node0 restarts and catches up across several epoch transitions. Node2's `simd` data is rolled back to an older backup, and the node replays the missing blocks from consensus storage. The app hash matches on every node afterwards.

## Adding another consensus engine

Call `commonware_abci::Driver`:

- `build_proposal(ctx, exclude, wait)`: get the txs for a block when this node leads.
- `finalize(FinalizedBlock { …, last_commit })`: execute finalized blocks in order. This runs the authoritative `ProcessProposal`, then `FinalizeBlock` + `Commit`. It is idempotent, so replays are safe.
- `validators_at(height)`, `app_hash_at(height)`, `block_hash_at(height)`: derive participant sets and build or verify state commitments.
- `rpc::serve(driver, cfg)`, and relay `driver.subscribe_gossip()` ⇄ `driver.receive_tx()` over your p2p layer.

## Lessons encoded in the driver

- The ABCI socket server only flushes on `Flush`, so every request is followed by a `Flush`.
- Never interleave `ProcessProposal` with `FinalizeBlock`/`Commit`. SDK optimistic execution would overwrite the in-flight finalize state.
- `ProcessProposal.proposed_last_commit` must be identical to `FinalizeBlock.decided_last_commit`, because OE reuses the `ProcessProposal` request.
- Hold the mempool lock across `Commit` and recheck. Otherwise a `CheckTx` that slips in between sees stale sequence numbers.
- Write the index before `Commit`, never after.

## Remaining limitations

- **Equal-weight consensus.** Simplex has no voting power. App power decides membership (power > 0) and is passed back in `decided_last_commit`, but every participant has one vote. Weighted BFT would need a different Commonware scheme.
- **No snapshot state sync.** New nodes replay from genesis (marshal backfill + execution). ABCI snapshots (`OfferSnapshot`/`ApplySnapshotChunk`) plus a marshal floor at an attested height would be the next step.
- **Misbehavior isn't forwarded.** Simplex detects equivocation, but the evidence isn't passed to the app as ABCI `misbehavior`, so x/evidence doesn't slash it. To be deterministic it would have to be embedded in blocks the way attestations are.
- **No IBC light client.** The RPC can't serve CometBFT light-client headers or commits, so IBC relayers won't work. That needs a light client for simplex certificates.
- **Static `--observers`.** The list of full nodes allowed to connect is set by config, not on-chain.
- **One key for p2p and consensus.** The validator key is both the p2p identity and the consensus key, as in Commonware's own examples. Separating them would need an on-chain key directory.
- **Fixed epoch length.** The epoch length is a CLI flag that must match on every node; it isn't in genesis.
- **Attestation lag.** Attestations refer to the proposer's last executed block, usually height − 1, so `decided_last_commit` can occasionally refer to an older height or be empty.
