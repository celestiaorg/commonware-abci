# commonware-abci

Run a Cosmos SDK chain (or any ABCI application) on [Commonware](https://github.com/commonwarexyz/monorepo) consensus instead of CometBFT. Tested with the SDK's reference chain `simd` (v0.53.4, v0.55.1) and with **[celestia-app](#running-celestia-app)** (v11.0.0).

> [!WARNING]
> **Experimental and unaudited.** This code has not been security audited and is not ready for production. Use it for research, testing and local devnets only, and not on any network that secures real value. Interfaces, wire formats and on-disk formats may change without notice. It is provided as is, without warranty of any kind.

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

In ABCI, the **application is the server** (the SDK listens on `:26658`) and the **consensus engine is the client**. This repo is the consensus side: a consensus-agnostic ABCI layer, with two engines built on it:

- **`abci-simplex`**: Commonware simplex. It is stake-weighted and supports epochs, double-sign slashing and state sync, and is tested end to end.
- **`abci-multimmit`** (experimental): Commonware **Multimmit**, where every validator runs its own producer chain in parallel. Multimmit is not released yet; see [multimmit/README.md](multimmit/README.md) for how to run it and its limitations. Commonware has no Minimmit implementation, so there is no Minimmit engine.

## Layout

| Path | What |
|---|---|
| `abci/` (`commonware-abci`) | Generic layer with no Commonware dependency. It provides: <br>• the ABCI socket client (CometBFT v0.38 wire format, which v0.40 keeps compatible), including the snapshot calls<br>• genesis, validator key and node key parsing<br>• `Driver`: handshake, mempool, `PrepareProposal` and execution (with `decided_last_commit` and `misbehavior`), validator-set history, snapshot restore<br>• a persistent redb index with a CometBFT event-query engine<br>• a CometBFT-compatible RPC over HTTP and websocket, with a hook for engine-specific methods |
| `simplex/` (`abci-simplex` binary) | Commonware simplex plus marshal, wired to the `Driver`: block format, epochs and stake weights, the consensus registry, evidence, state sync, and tx/registry gossip. |
| `multimmit/` (`abci-multimmit` binary) | Experimental Multimmit engine on the same `Driver`. It is a separate cargo workspace pinned to an unreleased Commonware commit, and has its own vendored `commonware-cryptography` (signing-keys patch). See [multimmit/README.md](multimmit/README.md). |
| `vendor/` | `commonware-cryptography` and `commonware-consensus` 2026.11.0 with a small patch for stake-weighted quorums and separate signing keys ([vendor/README.md](vendor/README.md)). |
| `scripts/build-simd.sh` | Builds the SDK reference chain `simd`. Defaults to v0.53.4; set `SDK_VERSION=v0.55.1` for the newer one. |
| `scripts/build-celestia-app.sh` | Builds celestia-app (standalone, v11.0.0 by default) into `build/celestia-appd`. |
| `scripts/celestia-node.sh`, `scripts/da-light.py` | Run a celestia-node bridge + light node against an `APP=celestia` devnet, and check blobs and sampling on the light node ([docs/celestia-node.md](docs/celestia-node.md)). |
| `scripts/devnet.sh` | Starts and stops N stake-weighted validators plus F full nodes (`simd` + `abci-simplex` each; `abci-multimmit` with `ENGINE=multimmit`; `celestia-appd` with `APP=celestia`). Also adds nodes after genesis. |
| `explorer/` | Browser explorer: live blocks, validator map, and a Lumina light node (wasm) in the page that verifies Commonware certificates and samples each data square, drawn cell by cell ([explorer/README.md](explorer/README.md)). |
| `scripts/deploy/` | Public devnet on Vultr across regions, with bridge, blob generator and explorer (`vultr.py up/status/down`), and binary rollouts (`rollout.sh`) ([docs/devnet-deploy.md](docs/devnet-deploy.md)). |
| `scripts/e2e.py` | End-to-end test of simplex (see below), against `simd` or, with `APP=celestia`, celestia-app. |
| `scripts/smoke-multimmit.py`, `scripts/join-multimmit.py` | Multimmit devnet tests: tx ordering and app-hash agreement; validators joining and leaving across epochs. |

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

Multimmit (needs ≥ 6 validators; details in [multimmit/README.md](multimmit/README.md)):

```sh
(cd multimmit && cargo build --release)          # -> multimmit/target/release/abci-multimmit
export ENGINE=multimmit N=6 F=1 STAKES=100,100,100,100,100,100
scripts/devnet.sh start                          # 6 validators + 1 full node
python3 scripts/smoke-multimmit.py               # txs via every node, app-hash agreement
curl -s localhost:26657/multimmit_epoch          # validators = producer chains
scripts/devnet.sh stop
```

## Running celestia-app

[celestia-app](https://github.com/celestiaorg/celestia-app) runs unmodified as the ABCI
application of `abci-simplex`, in place of celestia-core:

```sh
scripts/build-celestia-app.sh                    # -> build/celestia-appd (v11.0.0, standalone)
cargo build --release
APP=celestia python3 scripts/e2e.py              # the full e2e test plus a blob phase (~4 min)

APP=celestia scripts/devnet.sh start             # 4 validators + 1 full node, denom utia
C=build/celestia-appd; KR="--keyring-backend test"; H=.devnet/val0
$C tx bank send alice $($C keys show bob -a $KR --home $H) 1000utia --fees 2000utia \
  --chain-id simplex-devnet-1 $KR --home $H --node tcp://127.0.0.1:26657 --yes
echo '{"Blobs":[{"namespaceID":"0x636f6d6d6f6e77617265","blob":"0x68656c6c6f"}]}' > /tmp/blobs.json
$C tx blob pay-for-blob --input-file /tmp/blobs.json --from alice --fees 2000utia \
  --chain-id simplex-devnet-1 $KR --home $H --node tcp://127.0.0.1:26657 --yes
curl -s localhost:26657/block | jq '.result.block.header.data_hash, .result.block.data.square_size'
APP=celestia scripts/devnet.sh stop
```

`APP=celestia` makes `devnet.sh` use `build/celestia-appd`, the `utia` denom, gentx fees (the
app enforces a minimum gas price), and `celestia-appd start --with-comet=false --transport socket
--force-no-bbr`. Nodes' local minimum gas price is 0.004 utia/gas (`app.toml`), so give txs fees
accordingly.

celestia-core extends ABCI, and the driver implements those extensions:

- **Data square.** `PrepareProposal` returns the block's data square size and data root as
  extra protobuf fields (`square_size = 2`, `data_root_hash = 3`). The proposer stores them in the
  simplex block, and every node passes them back to `ProcessProposal` (`square_size = 9`,
  `data_root_hash = 10`), where celestia-app rebuilds the square and rejects any mismatch. The
  RPC serves the data root as the block header's `data_hash` and `data.square_size`.
- **Blob transactions.** As in celestia-core, `BlobTx` wrappers go to `CheckTx`,
  `PrepareProposal` and `ProcessProposal` whole, but `FinalizeBlock` receives only the inner SDK
  transaction (the blobs are committed by the data root, not executed). A `BlobTx` hashes as its
  inner transaction (`tx` lookups by hash match celestia-core). As in celestia-core, `/block` returns the transactions as proposed (blobs
  included, so the data square can be rebuilt), while `/tx` and `Tx` events return the executed
  inner transaction.
- **Sizes.** Transactions may be up to 8 MiB (celestia's `MaxTxSize`) and blocks up to the
  app's `block.max_bytes` (32 MiB by default). The e2e test submits a 1.5 MB blob through the full
  node.

The driver turns these on when the app reports itself as `celestia-app` in the ABCI `Info`
handshake; nothing changes for other apps. A proposer that can't run `PrepareProposal` (the app
is still executing the parent) proposes an empty block with the empty square's commitment,
instead of transactions without a data root.

**celestia-node** (bridge + light nodes, data availability sampling): `abci-simplex --grpc`
(or `abci-multimmit --grpc`) serves celestia-core's gRPC `BlockAPI`, with Tendermint-shaped headers whose commits carry the
Commonware finalization certificate's signatures, plus a per-height proof that light clients
verify them with. See [docs/celestia-node.md](docs/celestia-node.md) for running a bridge and a
light node against the devnet (`scripts/celestia-node.sh`, `scripts/da-light.py`).

What the e2e test shows with celestia-app (`APP=celestia`), in addition to phases 1–7 below,
which all pass unchanged (x/evidence slashes celestia's 2% for double signing):

- PayForBlobs of 2 KB, 2 × 100 KB and 1.5 MB, submitted through node0, node2 and the full node,
  commit with code 0 and `EventPayForBlobs`, in squares of size 4, 32 and 64.
- Every node has the same data root at every height, and celestia-app accepts every proposal in
  `ProcessProposal`.
- A new node state-syncs from a celestia-app snapshot and matches the validators' app hashes.

Limitations specific to celestia-app:

- **celestia-node needs a fork.** Bridge and light nodes work, with light nodes verifying
  Commonware finalization certificates and sampling squares, using the `commonware` branch of
  celestia-node ([docs/celestia-node.md](docs/celestia-node.md)). Stock celestia-node rejects
  the headers, which carry Commonware rather than Tendermint signatures.
- **No app-version upgrades.** The standalone build embeds only the latest app version, and the
  driver doesn't follow app-version changes signalled through x/signal. Upgrading means
  replacing the binary on every node at the same height.
- **Mempool.** FIFO with re-check after each block; it ignores the priority and sequence that
  celestia-app's `CheckTx` returns and the `QuerySequence` ABCI method.
- **Timeouts.** The timeouts celestia-app returns from `Info`/`InitChain` (`timeout_commit`, …)
  are ignored; block time comes from the genesis `simplex.block_time_ms`.
- **`abci-multimmit`** runs celestia-app too, with celestia-node bridge and light nodes:
  every node runs `PrepareProposal` on each sealed batch, and producers attest executed blocks
  (data root, app hash) in their producer blocks, which light nodes verify through L-QCs. See
  [docs/multimmit-celestia.md](docs/multimmit-celestia.md).

## Node commands

```sh
abci-simplex start --home H --abci tcp://… --p2p … --rpc … [--bootstrappers <nodekey>@ip:port] \
                   [--state-sync [--state-sync-trust <height>:<block hash>]]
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
  "observers": [ "<node key of a full node>", ... ],
  "power_reduction": 1000000,                         // optional, tokens per unit of power
  "genesis_validators": { "<consensus key>": 300 }    // optional, see below
}
```

`genesis_validators` is only needed if the genesis validator set can't be derived from the app's
genesis state, i.e. from gentxs or an exported staking genesis. State sync uses that set as its
trust root. Every node that runs `InitChain` logs whether the derived set matches the real one.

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

### Epochs and transition certificates
Epochs end at ABCI heights divisible by `epoch_length`: epoch 0 is heights 1–`len`, and epoch `e` is `e·len+1`–`(e+1)·len`. SDK snapshots (`snapshot-interval = epoch_length`) therefore fall exactly on epoch boundaries.

- **Next epoch's configuration:** the state *after executing the last block* of epoch `e`. It consists of the app's validators with power, plus the registry (node-key bindings, observers, nonces). A change anywhere in epoch `e`, including its last block, takes effect in epoch `e+1`.
- **Transition certificate:** execution happens after finality, so no block of epoch `e` can commit to that state. Instead, after executing the last block, every validator of epoch `e` signs a statement over:
  - the new epoch,
  - the last block's digest,
  - the resulting app hash,
  - the digest of the new configuration.

  The incoming validators collect these signatures over the sync channel (about 200 ms on the devnet). The first block of epoch `e+1` must carry the certificate: the configuration plus signatures from more than 2/3 of epoch `e`'s stake. Validators check it against their own state before voting, and halt if a finalized one differs.
- **Running epochs:** an orchestrator runs one simplex engine per epoch on its own p2p sub-channel. It tracks validators as primary peers and observers as secondary peers.

Each certificate proves the next validator set and the boundary app hash using only the previous validator set. That is what lets state sync start from genesis.

### Double-signing evidence
Simplex reports conflicting notarizes or finalizes, and nullify+finalize, for the same view. Engines keep full votes for recent views (`track_historical_votes`), so a conflicting vote that arrives late can still be proven.

1. Proposers include pending evidence in blocks, and validators verify both signatures before voting.
2. On execution, the evidence goes to the app as ABCI `misbehavior` (`DUPLICATE_VOTE`).
   Each entry carries the **height of the double-signed vote**: the height a block proposed in the offending view has, or would have had, on the canonical chain. That is one above the closest ancestor proposed in an earlier `(epoch, view)`; every block records its view. The proposer computes it from the block's ancestry, validators recompute it before voting, and it becomes ABCI `Misbehavior.height`, so x/evidence slashes as of the infraction.
3. x/evidence then slashes the validator 5%, jails it and tombstones it.
4. The resulting validator-set change removes it from consensus at the next epoch.

### State sync
A new node starts with an empty app and `--state-sync`. **No trusted hash is needed.**

1. **Trust root:** the genesis validator set, derived from `genesis.json`. That means bonded validators of an exported staking genesis, or gentxs, with power = tokens / `power_reduction`, capped at `max_validators`. Every node that runs `InitChain` checks the derivation against the real result and logs whether it matches. Chains where it can't be derived can set `simplex.genesis_validators` explicitly.
2. **Hop forward:** fetch transition certificates in batches and verify each with the previous epoch's validator set.
3. **Verify the tip:** check the peer's latest finalization with its epoch's set, and download the blocks from the snapshot to the tip, which are linked by parent hashes.
4. **Restore:** pick a snapshot at an epoch boundary whose transition is verified, restore it over ABCI (`OfferSnapshot`/`ApplySnapshotChunk`), and check the app hash against the certificate.
5. **Catch up:** execute the remaining blocks and start marshal from the tip (`Start::Floor`).

`--state-sync-trust <height>:<hash>` is still available. It starts from a trusted block's epoch instead of genesis: faster on long chains, and immune to long-range attacks. Every node stores every transition certificate and serves them, so a state-synced node can serve the next one.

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
4. **Registry and join:** node4 binds its node key on chain, runs `create-validator`, and joins the set in the very next epoch under its node key, then signs.
5. **Double signing:** node3 runs in equivocation test mode (`ABCI_SIMPLEX_TEST_EQUIVOCATE=1`). The evidence is committed with the exact height of the double-signed view, which matches the height x/evidence records. x/evidence slashes exactly the app's `slash_fraction_double_sign` (5% for simd, 2% for celestia-app) and tombstones node3, node3 leaves the consensus set in the next epoch, and the chain continues.
6. **On-chain observer and state sync:** a validator admits node5 with `registry add-observer`. Node5 runs `--state-sync` with no trusted hash. It verifies validator sets from genesis through the transition certificates, restores the latest boundary snapshot (height 100) certified by one, and follows the chain with identical app hashes.
7. **Final checks:**
   - identical app hashes on every honest node;
   - only the double-signer is jailed;
   - light validators are recorded in recent commits;
   - every epoch start carries a transition certificate;
   - no ERROR lines in the logs, and the app accepted every finalized block in `ProcessProposal`.

With `APP=celestia`, phase 2b adds blobs and data roots (see [Running celestia-app](#running-celestia-app)).

## Adding another consensus engine

Call `commonware_abci::Driver`:

- `build_proposal(ctx, exclude, wait)`: get the txs for a block when this node leads, plus the app's data commitment (`Proposal::data`, set by celestia-app). Carry `data` in your block unchanged.
- `finalize(FinalizedBlock { …, last_commit, data })`: execute finalized blocks in order. This runs the authoritative `ProcessProposal`, then `FinalizeBlock` + `Commit`. It is idempotent, so replays are safe.
- `validators_at(height)`, `app_hash_at(height)`, `block_hash_at(height)`: derive participant sets and build or verify state commitments.
- `rpc::serve(driver, cfg)`, and relay `driver.subscribe_gossip()` ⇄ `driver.receive_tx()` over your p2p layer.

## Lessons encoded in the driver

- The ABCI socket server only flushes on `Flush`, so every request is followed by a `Flush`.
- Never interleave `ProcessProposal` with `FinalizeBlock`/`Commit`. SDK optimistic execution would overwrite the in-flight finalize state.
- `ProcessProposal.proposed_last_commit` must be identical to `FinalizeBlock.decided_last_commit`, because OE reuses the `ProcessProposal` request.
- Hold the mempool lock across `Commit` and recheck. Otherwise a `CheckTx` that slips in between sees stale sequence numbers.
- Write the index before `Commit`, never after.

## Remaining limitations

These apply to `abci-simplex`. For celestia-app-specific ones see [Running celestia-app](#running-celestia-app). For `abci-multimmit`'s limitations (no double-sign slashing, equal votes instead of stake weights, no downtime slashing, no cross-epoch catch-up or state sync), see [multimmit/README.md](multimmit/README.md#limitations).


- **No IBC light client.** The RPC doesn't serve CometBFT light-client headers or commits, so IBC relayers won't work. A simplex light client could reuse the same epoch-hopping verification that state sync uses.
- **Long-range attacks on genesis-rooted state sync.** As with any proof-of-stake light client that follows validator sets from genesis, a syncing node trusts that old validators don't collude after unbonding. `--state-sync-trust` removes that assumption.
- **Validator changes wait for the epoch boundary.** They take effect at the next epoch, not the next block as in CometBFT. Use a shorter `epoch_length` for faster changes, at the cost of more transition certificates.
- **Outgoing validators must sign the transition.** Validators holding more than 2/3 of the outgoing stake must still be online right after the last block of their epoch to sign it. In CometBFT, departing validators likewise keep signing until their removal takes effect.
- **Vendored Commonware patch.** Stake weights and separate signing keys need about 200 lines in two Commonware crates. They should be upstreamed; until then, Commonware updates mean rebasing [`vendor/weighted-quorum.patch`](vendor/weighted-quorum.patch).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
The vendored crates in `vendor/` are © Commonware, Inc., under the same dual license (their license files are in each crate directory).
