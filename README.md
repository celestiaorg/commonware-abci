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
| `abci/` (`commonware-abci`) | Generic layer with no Commonware dependency. It provides: <br>• the ABCI socket client (CometBFT v0.38 wire format, which v0.40 keeps compatible), including the snapshot calls<br>• genesis, validator key and node key parsing<br>• `Driver`: handshake, mempool, `PrepareProposal` and execution (with `decided_last_commit` and `misbehavior`), validator-set history, snapshot restore<br>• a persistent redb index with a CometBFT event-query engine<br>• a CometBFT-compatible RPC over HTTP and websocket, with a hook for engine-specific methods |
| `simplex/` (`abci-simplex` binary) | Commonware simplex plus marshal, wired to the `Driver`: block format, epochs and stake weights, the consensus registry, evidence, state sync, and tx/registry gossip. |
| `vendor/` | `commonware-cryptography` and `commonware-consensus` 2026.11.0 with a small patch for stake-weighted quorums and separate signing keys ([vendor/README.md](vendor/README.md)). |
| `scripts/build-simd.sh` | Builds the SDK reference chain `simd`. Defaults to v0.53.4; set `SDK_VERSION=v0.55.1` for the newer one. |
| `scripts/devnet.sh` | Starts and stops N stake-weighted validators plus F full nodes (`simd` + `abci-simplex` each). Also adds nodes after genesis. |
| `scripts/e2e.py` | End-to-end test (see below). |

## Quick start

```sh
scripts/build-simd.sh                 # Go simd -> build/simd
cargo build --release                 # Rust consensus -> target/release/abci-simplex
python3 scripts/e2e.py                # full test (~4 min, starts/stops the devnet)

scripts/devnet.sh start               # 4 validators (power 300/300/100/100) + 1 full node
build/simd tx bank send alice <addr> 100stake --chain-id simplex-devnet-1 \
  --keyring-backend test --home .devnet/val0 --node tcp://127.0.0.1:26657 --yes
curl -s localhost:26657/simplex_epoch          # current validator set, node keys, observers
scripts/devnet.sh stop
```

Node commands:

```sh
abci-simplex start --home H --abci tcp://… --p2p … --rpc … [--bootstrappers <nodekey>@ip:port] \
                   [--state-sync-trust <height>:<block hash>]
abci-simplex show-node-key --home H            # p2p identity (config/node_key.json)
abci-simplex show-validator-key --home H       # consensus key (config/priv_validator_key.json)
abci-simplex registry --home H --node http://… bind-node-key | add-observer <key> | remove-observer <key>
```

## Configuration in genesis

The SDK ignores unknown top-level sections of `genesis.json`, so the consensus parameters every node
must share are stored there:

```json
"simplex": {
  "epoch_length": 20,
  "block_time_ms": 1000,
  "node_keys": { "<validator consensus key>": "<node key>", ... },
  "observers": [ "<node key of a full node>", ... ]
}
```

Nothing that must match across nodes is a command-line flag. Changes after genesis go through
the on-chain registry (see below).

## Design

### Execution model: order first, execute after finality
Simplex finalizes blocks of opaque txs. Marshal delivers them in height order to the executor, which runs `FinalizeBlock` + `Commit` and acknowledges each block only after the commit.

- **`ProcessProposal` runs at execution time.** At that point the app is exactly at the parent, so every honest node reaches the same verdict. A rejected block is executed with no txs.
- **`PrepareProposal` runs when the proposer's app is at the parent.** It only shapes the proposer's own block.

### Attestations: app-hash commitment and `LastCommit`
A block can't commit to the state it produces. Instead, each proposer embeds an **attestation** of the latest block it has executed: that block's finalization certificate plus the app hash it produced. This plays the role of CometBFT's `LastCommit` + `AppHash`.

- **Before voting**, validators compare the attested app hash with their own and verify the certificate. A diverged proposer can't get a block notarized.
- **After finalization**, a node whose own app hash differs from an attested one halts.
- **`decided_last_commit`** lists each epoch validator with its power, marked signed or absent. The attestation also carries **late finalize votes**: votes the proposer received after the certificate was already complete. A weighted certificate stops at > 2/3 of the stake, so without them, small validators whose votes arrive a little later would be recorded as absent and jailed for downtime. The end-to-end test caught exactly this.

### Stake-weighted consensus
- **Quorums:** certificates need signers holding more than 2/3 of the stake, using the app's voting power. This comes from the vendored patch.
- **Leaders:** chosen in proportion to stake by smooth weighted round-robin (`epochs::Weighted`).
- **Effect:** two validators holding 75% of the stake can finalize on their own, while three of four validators holding only 62.5% cannot.

### Keys
Each node has two keys:
- **Node key** (`config/node_key.json`): its p2p identity.
- **Consensus key** (`config/priv_validator_key.json`): signs votes; this is the SDK validator key.

Simplex participants are identified by node key and verified against consensus keys; this also comes from the vendored patch. Genesis validators' node keys are in genesis. New validators register theirs on chain with `registry bind-node-key`.

### On-chain consensus registry
`RegistryTx`s are signed by a consensus key, carry a nonce, are gossiped over p2p and included in blocks by proposers. Each node applies them deterministically when it executes a block. There are three actions:

| Action | Who may sign | Effect |
|---|---|---|
| `BindNodeKey` | any validator, for itself | Binds its consensus key to its node key. |
| `AddObserver` | any current validator | Allows a full node onto the network. |
| `RemoveObserver` | any current validator | Removes a full node. |

### Epochs and committed configurations
Epoch `e` covers heights `[e·len, (e+1)·len − 1]`.

- **Input:** the configuration of epoch `e+1` is computed from the state after the *first* block of epoch `e`. It consists of:
  - the app's validators with their power,
  - the registry: node-key bindings, observers and nonces.
- **Commitment:** the last block of epoch `e` must contain that configuration. Validators check it against their own before voting.
- **Running epochs:** an orchestrator runs one simplex engine per epoch on its own p2p sub-channel, and tracks validators as primary peers and observers as secondary peers.
- **Effect:** validator-set changes (create-validator, unbonding, jailing) take effect one to two epochs later.

### Double-signing evidence
Simplex reports conflicting notarizes or finalizes, and nullify+finalize, for the same view. Engines keep full votes for recent views (`track_historical_votes`), so a conflicting vote that arrives late can still be proven.

1. Proposers include pending evidence in blocks, and validators verify both signatures before voting.
2. On execution, the evidence goes to the app as ABCI `misbehavior` (`DUPLICATE_VOTE`).
3. x/evidence then slashes the validator 5%, jails it and tombstones it.
4. The resulting validator-set change removes it from consensus at the next epoch.

### State sync
Snapshots are taken every `epoch_length` blocks (`snapshot-interval`), at exactly the heights whose validator set and registry are committed on chain. A new node starts with an empty app and `--state-sync-trust <height>:<hash>`, a weak-subjectivity checkpoint like CometBFT's `trust_hash`. It then:
1. Fetches the trusted block and walks back to the previous epoch's last block, which commits to the trusted epoch's configuration.
2. Moves forward one epoch at a time. Each epoch's last block is verified by its finalization (> 2/3 of the stake) and commits to the next epoch's configuration.
3. Verifies the peer's latest finalized block, and downloads the blocks between the snapshot and that tip, which are linked by parent hashes.
4. Restores the SDK snapshot over ABCI (`OfferSnapshot`/`ApplySnapshotChunk`) and checks the restored app hash against a finalized attestation.
5. Executes the blocks up to the tip and starts marshal from that finalization (`Start::Floor`).

Blocks, finalizations, snapshot lists and chunks are served by every node on a dedicated p2p channel.

### Persistence and recovery
- **Index:** the block, tx and event index, the validator-set history and the consensus metadata (epoch configs, registry, state-sync floor) live in redb. They are written before `Commit`, so a crash re-executes the block and writes the same records again.
- **App behind consensus:** if the app is behind (e.g. restored from an older backup), the node replays the missing blocks from marshal's archive.

### RPC
**CometBFT subset:**
- **Methods:** `health`, `status`, `net_info`, `genesis`, `abci_info`, `abci_query` (with proofs), `broadcast_tx_{async,sync,commit}`, `tx`, `tx_search`, `block`, `block_search`, `block_results`, `validators`, `(num_)unconfirmed_txs`.
- **Transports:** HTTP POST, URI form, and websocket with `subscribe`.

**Simplex extensions:**
- `simplex_epoch`: participants with node keys, consensus keys and power, plus observers.
- `simplex_registry`: the current registry state.
- `simplex_submit`: submit a registry tx.

## What the e2e test checks

Setup: 4 genesis validators with power 300/300/100/100, 1 genesis full node, 20-block epochs, and one node that joins later through state sync.

1. **Genesis config and keys:** epoch 0 comes from genesis with the right powers. Every validator's node key differs from its consensus key, and the full node is an observer.
2. **Txs and RPC:**
   - a 10-tx burst is executed on all nodes with identical balances;
   - websocket subscriptions and `tx_search` work;
   - app hashes are identical, and `decided_last_commit` lists the real signers.
3. **Stake weighting:**
   - Heavy validators propose about 3× more blocks.
   - With node2 and node3 stopped (2 of 4 validators, 25% of stake), the chain keeps finalizing.
   - With only node0 stopped (3 of 4 validators up, 62.5% of stake), the chain halts, and it resumes when node0 returns.
4. **Registry and join:** node4 binds its node key on chain, runs `create-validator`, joins the set at an epoch boundary under its node key, and signs.
5. **Double signing:** node3 runs in equivocation test mode (`ABCI_SIMPLEX_TEST_EQUIVOCATE=1`). The evidence is committed, x/evidence slashes 5% and tombstones node3, it leaves the consensus set, and the chain continues.
6. **On-chain observer and state sync:** a validator admits node5 with `registry add-observer`. Node5 state-syncs from a trusted height of 25, restores the height-120 snapshot, verifies it, and follows the chain with identical app hashes.
7. **Final checks:**
   - identical app hashes on every honest node;
   - only the double-signer is jailed;
   - light validators are recorded in recent commits;
   - no ERROR lines in the logs.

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

- **No IBC light client.** The RPC doesn't serve CometBFT light-client headers or commits, so IBC relayers won't work. A simplex light client could reuse the same epoch-hopping verification that state sync uses.
- **Weak-subjectivity trust for state sync.** As with CometBFT, a syncing node needs a trusted recent block hash. Its trust root can't be derived from genesis alone, because the genesis validator set is only known after `InitChain`.
- **Validator-set changes lag one to two epochs.** That is the price of committing every epoch's configuration in the previous epoch, which is what keeps snapshots and light clients verifiable.
- **Infraction height is approximate.** Evidence is reported at the height of the block that includes it, minus one, rather than the exact height of the double-signed view. The SDK uses this height only for age checks and for which unbondings to slash.
- **Vendored Commonware patch.** Stake weights and separate signing keys need about 200 lines in two Commonware crates. They should be upstreamed; until then, Commonware updates mean rebasing [`vendor/weighted-quorum.patch`](vendor/weighted-quorum.patch).
