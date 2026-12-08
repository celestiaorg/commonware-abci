# abci-multimmit

Runs a Cosmos SDK chain (or any ABCI application) on Commonware's
[Multimmit](https://github.com/commonwarexyz/monorepo/tree/aaa1b89a513eea51d4e2ed83cc7c7ec6dcb2a3b9/consensus/src/multimmit)
consensus instead of CometBFT. It uses the same ABCI driver, RPC and `simd` setup as `abci-simplex`.

> **Experimental.** Multimmit is not released yet. This crate pins Commonware to a commit
> (`aaa1b89a5`) of the Multimmit draft PR
> ([commonwarexyz/monorepo#4995](https://github.com/commonwarexyz/monorepo/pull/4995)), so it is a
> **separate cargo workspace**. `abci-simplex` stays on the released 2026.11.0 crates. Read the
> [limitations](#limitations) before relying on it.

## How it differs from simplex

Simplex has one leader propose each block. In Multimmit, **every validator runs its own producer
chain** of transaction blocks, and the validators vote on all chains in parallel. A leader's
finalized view fixes a total order over the producer blocks that were finalized so far.

| | `abci-simplex` | `abci-multimmit` |
| --- | --- | --- |
| Who proposes | One leader per view | Every validator, all the time (one producer chain each, indexed by sorted node key) |
| Fault tolerance | n ≥ 3f + 1 | n ≥ 5f + 1. At least **6 validators** are needed to tolerate one fault, and the devnet needs N ≥ 6 to make progress |
| Quorums | Stake-weighted (vendored patch) | **Equal votes** per validator |
| ABCI block | One per finalized simplex block | One per *batch* of finalized producer blocks (see below) |

How it maps onto ABCI:

- **Lanes.** A transaction goes to one producer, chosen from its first signer's public key (from the
  SDK `TxRaw.auth_info_bytes`). All of an account's transactions therefore land on the same chain,
  in sequence order. Transactions the node can't parse fall back to the tx hash. If a transaction's
  owning producer hasn't included it within a few seconds, any producer may include it, so one slow
  validator can't censor a lane.
- **Producer blocks.** A producer block holds `{timestamp, txs, registry txs}`. Before voting on
  another producer's block, a validator checks its size limits and that its timestamp is no more
  than 3 s ahead of local time. A producer with an empty mempool still emits empty blocks, so block
  time keeps advancing.
- **Sealing ABCI blocks.** Marshal delivers finalized producer blocks of all chains in one order,
  followed by `Boundary` markers. At a boundary, the executor seals the blocks collected so far into
  one ABCI block. It does so when the newest producer timestamp is at least `block_time_ms` past
  the previous ABCI block, or when the batch is large. Every node runs the same rule on the same
  input, so every node builds the same ABCI blocks:
  - height = previous height + 1
  - time = max(previous + 1 ms, newest producer timestamp)
  - txs = the transactions concatenated in output order
  - proposer = the producer with the most transactions in the batch
- **Epochs.** One Multimmit instance runs per epoch, on p2p mux sub-channels. The validator set of
  epoch `e + 1` comes from the SDK state after the last block of epoch `e`. As with simplex, a
  `create-validator` or unbond takes effect in the next epoch.
- **Keys and registry.** Peers identify each other by node key (`config/node_key.json`) and sign
  with their consensus key (`config/priv_validator_key.json`). The on-chain consensus registry
  (bind-node-key, add/remove observer) is the same as simplex's. Full nodes follow as observers.

The genesis section is shared with simplex and still named `"simplex"`. Of its fields, Multimmit
reads `epoch_length`, `block_time_ms`, `observers` and `node_keys`.

## Build

```sh
scripts/build-simd.sh                                   # Go simd -> build/simd (SDK v0.53.4)
(cd multimmit && cargo build --release)                 # -> multimmit/target/release/abci-multimmit
```

Rust 1.95 is pinned in `multimmit/rust-toolchain.toml`. Cargo fetches the Commonware crates from
git at the pinned commit.

## Run a devnet

`scripts/devnet.sh` drives both engines. With `ENGINE=multimmit` it starts `abci-multimmit`
instead of `abci-simplex`:

```sh
export ENGINE=multimmit N=6 F=1 STAKES=100,100,100,100,100,100 EPOCH_LENGTH=20
scripts/devnet.sh start          # 6 validators + 1 full node; ports below
scripts/devnet.sh status
scripts/devnet.sh logs 0         # tail node 0's log
scripts/devnet.sh stop
```

Node *i* listens on:
- `26658+10i`: ABCI, served by `simd`
- `26657+10i`: CometBFT-compatible RPC
- `3000+i`: p2p

Each node runs two processes:

```sh
simd start --home .devnet/val0 --with-comet=false --transport socket --address tcp://127.0.0.1:26658
abci-multimmit start --home .devnet/val0 --abci tcp://127.0.0.1:26658 \
  --p2p 127.0.0.1:3000 --rpc 127.0.0.1:26657 \
  --bootstrappers <node key of val1>@127.0.0.1:3001,...
```

### Send transactions

The RPC is CometBFT-compatible, so the normal SDK CLI works:

```sh
B=$(build/simd keys show bob -a --keyring-backend test --home .devnet/val0)
build/simd tx bank send alice $B 1000stake --chain-id simplex-devnet-1 \
  --keyring-backend test --home .devnet/val0 --node tcp://127.0.0.1:26657 --yes
build/simd q bank balances $B --node tcp://127.0.0.1:26667     # read through another node
```

### Inspect consensus

```sh
curl -s localhost:26657/multimmit_epoch          # current epoch: validators (chain index, node key,
                                                 #   consensus key, power), observers, height range
curl -s 'localhost:26657/multimmit_epoch?epoch=2'
curl -s localhost:26657/multimmit_registry       # on-chain node-key bindings, observers, nonces
```

### Add a validator

A full node (here node 6) binds its node key on chain, then stakes. It joins the next epoch with
its own producer chain. Chain indices follow the epoch's participants sorted by node key, so
`multimmit_epoch` shows which chain is node 6's:

```sh
H=.devnet/val6
multimmit/target/release/abci-multimmit registry --home $H --node http://127.0.0.1:26657 bind-node-key
build/simd tx staking create-validator validator.json --from val6 --chain-id simplex-devnet-1 \
  --keyring-backend test --home $H --node tcp://127.0.0.1:26657 --yes
```

`validator.json` is the usual SDK file built from `simd comet show-validator --home $H`;
`scripts/join-multimmit.py` shows the whole flow. Other registry commands:
`abci-multimmit registry ... add-observer <node key>` and `... remove-observer <node key>`.
Use `abci-multimmit show-node-key --home H` and `abci-multimmit show-validator-key --home H` to
print a node's keys.

### Tests

With a devnet running (`ENGINE=multimmit N=6 F=1 ...`):

```sh
python3 scripts/smoke-multimmit.py   # 20 txs from one account, sent round-robin to all nodes:
                                     # all commit in sequence order, same app hash on every node
python3 scripts/join-multimmit.py    # node6 binds and creates a validator, then produces in the
                                     # next epoch; node5 unbonds and leaves the next epoch;
                                     # same app hash on all 7 nodes at every height
(cd multimmit && cargo test --release)
```

The smoke test sends its burst round-robin with consecutive sequence numbers, so give a fresh
devnet ~40 s before running it: a node that hasn't seen the previous producer blocks yet rejects
the next sequence in `CheckTx`.

### celestia-app and celestia-node

`APP=celestia` runs celestia-app (see the top-level README's *Running celestia-app*), and
`abci-multimmit --grpc` serves celestia-node bridges, with light nodes verifying L-QCs:

```sh
scripts/build-celestia-app.sh
ENGINE=multimmit APP=celestia N=6 F=1 STAKES=100,100,100,100,100,100 scripts/devnet.sh start
APP=celestia python3 scripts/smoke-multimmit.py   # + blobs: same data root on every node
```

Then follow [docs/celestia-node.md](../docs/celestia-node.md#on-multimmit) for the bridge and
light node. Producers attest the ABCI blocks they executed (block hash, time, data root, app
hash) in their producer blocks, and validators check those attestations against their own
execution before voting. Light nodes verify them through L-QCs. This also detects state
divergence: a diverged node logs `attestation differs from our execution`. Details in
[docs/multimmit-celestia.md](../docs/multimmit-celestia.md).

## Vendored patch

`multimmit/vendor/commonware-cryptography` is the pinned `commonware-cryptography` with
[`signing-keys.patch`](vendor/signing-keys.patch) applied. The patch lets peers identify each other
by node key while certificates verify against consensus keys. It is the signing-keys half of
`vendor/weighted-quorum.patch`, plus one function that only the newer crate has:
`verify_aggregates`, which checks V-QCs and L-QCs. Multimmit's consensus crate is used unmodified.

## Limitations

- **No double-sign slashing.** Multimmit detects a double-signer from two conflicting signed
  messages (proposal, vote, vote/novote or DA-vote equivocation), but its only response is to
  disconnect that peer. It never reports the proof, so the Cosmos app receives no `misbehavior`
  and nobody is slashed. Fixing this means patching Multimmit's consensus core to report the
  proof.
- **No stake weights.** Every validator gets an equal vote, whatever its bonded stake. SDK voting
  power decides only *who* is in the set. Stake-weighted quorums would need about 100 count-based
  thresholds in Multimmit's core turned into weight sums.
- **No downtime slashing.** `decided_last_commit` marks every validator of the set as having
  signed, so `x/slashing` never jails anyone for missed blocks. Recording the L-QC signers in
  blocks would fix this.
- **No catch-up across epochs, no state sync.** A node that was offline within the current epoch
  catches up in seconds. A node that misses an entire epoch can't recover, because peers stop
  serving the old epoch's instance, and must be rebuilt by copying another node's data. Simplex
  solves this with epoch transition certificates and snapshot state sync. Porting those to
  Multimmit is the next step.
- **At least 6 validators** (n ≥ 5f + 1); with fewer, the chain doesn't progress.
- **Pinned to an unreleased Commonware commit.** The Multimmit API and wire format may change
  before release.
- **Memory.** Commonware p2p reserves each channel's inbound buffers up front, sized by its rate
  quota times the number of peers it can hold. Rate quotas are kept at about 1024 msgs/s and
  `MAX_PEERS` at 32, so a node uses about 500 MB. Raise them together with care.
