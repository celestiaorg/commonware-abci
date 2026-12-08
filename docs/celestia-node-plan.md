# celestia-node on Commonware consensus (option A)

Goal: run unmodified-as-possible celestia-node bridge, full and light nodes against a celestia-app
chain whose consensus is `abci-simplex`, with **light nodes verifying Commonware finalization
certificates** instead of Tendermint commits. Data availability sampling (shrex, DASer, blob
proofs) is consensus-agnostic and stays unchanged.

Pinned versions: celestia-node v0.36.0 (celestia-app v11.0.0, celestia-core v0.42.8,
go-header v0.8.10).

## How a bridge gets blocks today

- The bridge dials the consensus node's app gRPC (`core.ip:9090`) and uses celestia-core's
  `tendermint.rpc.grpc.BlockAPI`: `BlockByHeight` (block parts + commit + validator set),
  `Commit`, `ValidatorSet`, `SubscribeNewHeights`, `Status`.
- In standalone mode (`--with-comet=false`) celestia's cosmos-sdk fork registers a **BlockAPI
  proxy** on 9090 that forwards to `config.toml` `rpc.grpc_laddr`
  (`server/start.go`, `server/grpc/block_api_proxy.go`). So if `abci-simplex` serves BlockAPI on
  `grpc_laddr`, stock bridges connect to 9090 unchanged.
- `partsToBlock` reassembles parts without Merkle proofs, so we can split the block proto into
  64 KiB parts with empty proofs.
- The bridge builds `ExtendedHeader{RawHeader, Commit, ValidatorSet, DAH}` through an injected
  `ConstructFn` (`header.MakeExtendedHeader`, supplied with fx), rebuilding the EDS from
  `block.Data.Txs` (BlobTxs included; see `e8068d8`).

## What celestia-node verifies (header/header.go)

`Validate()` (self-consistency): ValidateBasic of header/commit/valset, app version,
`ValidatorsHash == ValidatorSet.Hash()`, `DataHash == DAH.Hash()`, heights,
**`RawHeader.Hash() == Commit.BlockID.Hash`**, **`ValidatorSet.VerifyCommitLight`** (>2/3).

`Verify(trusted, untrusted)`: adjacent → `untrusted.ValidatorsHash == trusted.NextValidatorsHash`
and `untrusted.LastBlockID.Hash == trusted.Hash()`; non-adjacent →
**`trusted.ValidatorSet.VerifyCommitLightTrusting`** (>1/3 of trusted power), soft failure
if not enough power.

The bold checks are Tendermint-specific and are what the fork replaces.

## Design

### What is certified

A simplex finalization certificate signs, per validator (ed25519, consensus key),
`Finalize(Proposal{Round{epoch, view}, parent_view, payload})` under namespace
`union(union("_COMMONWARE_ABCI_SIMPLEX_", chain_id), "_FINALIZE")`. Quorum: signers holding
**> 2/3 of the epoch's voting power** (vendored `weighted-quorum.patch`).

`payload` is the block digest. Today it is `sha256(encode(block))`, which covers all
transactions, so a light client would need the whole block to link the certificate to the data
root. **Change:** `digest = sha256(header_bytes)`, where `header_bytes` is the block encoding
with `txs` replaced by `sha256(encode(txs))`. Light clients get `header_bytes` (a few KB), check
its hash against the certified payload and read the parent digest, height, time, proposer, data
root and epoch transition from it. (Consensus format change: existing devnets must restart.)

### Tendermint-shaped header served to the bridge

| Field | Value |
|---|---|
| `Height` | ABCI height |
| `Time` | block timestamp (ms) |
| `LastBlockID.Hash` | parent's simplex digest |
| `Commit.BlockID.Hash` (= `ExtendedHeader.Hash()`) | the block's simplex digest |
| `DataHash` | data root from `PrepareProposal` |
| `ValidatorsHash`, `NextValidatorsHash` | Tendermint hash of the epoch's validator set (next: the set of the epoch containing height+1, if known) |
| `AppHash` | app hash after the parent; certified by the block's attestation when it attests the parent (light header v2) |
| `ProposerAddress` | proposer's consensus address |
| `Commit.Signatures` | the certificate's ed25519 signatures as `CommitSig{flag commit, address, time, sig}`; absent for non-signers |

The header hash chain is therefore the simplex digest chain, which the certificates sign.

### Commonware proof

`CommonwareProof{header_bytes, epoch, view, parent_view}` per height, served by a small
`commonware.light.v1.LightAPI/Proof(height)` gRPC service next to BlockAPI on `grpc_laddr`.
The fork's `ConstructFn` fetches it and stores it in a new `ExtendedHeader` field (proto field 5),
so it travels with the header over header-sub and the header exchange.

### Verification in the fork (`header/commonware`)

`Validate()` when the proof is present:
1. all stock checks except the two Tendermint ones;
2. `sha256(header_bytes) == Commit.BlockID.Hash`; header bytes' height/time/parent/data root
   match `RawHeader` (`LastBlockID.Hash`, `DataHash`, …);
3. every commit signature verifies over the Finalize message for (epoch, view, parent_view,
   digest), signer looked up by address in `ValidatorSet`, signed power > 2/3 of total.

`Verify(trusted, untrusted)`:
- same epoch: `untrusted.ValidatorsHash == trusted.ValidatorsHash` (set fixed within an epoch),
  plus the stock hash link when adjacent;
- next epoch, adjacent: the untrusted block is the epoch's first and carries a transition
  certificate; it must verify against the trusted set (> 2/3) and its config must hash to
  `untrusted.ValidatorsHash`;
- otherwise (skipping): > 1/3 of the trusted set's power signed the untrusted certificate
  (Tendermint's trusting rule), soft failure if not.

`NextValidatorsHash` is never trusted (it is not certified).

### Cross-language test

The Rust side writes fixtures (header bytes, proofs, commits, validator sets, transition blocks,
tampered variants); the Go verifier must accept/reject exactly the same set.

## Status

All three milestones are done; see [celestia-node.md](celestia-node.md) for how to run it and
what is tested. Differences from the plan: the first block's parent link is not checked (its
parent is simplex's genesis block, which has no header).

## Milestones

1. Rust: header-bytes digest; Tendermint header/commit/valset per height; BlockAPI + LightAPI on
   `grpc_laddr`; devnet sets `grpc_laddr`. Check: stock `cel-shed`/bridge can fetch blocks.
2. Go fork: proof field, verifier, ConstructFn, fixtures. Check: unit tests + fixtures.
3. Devnet: bridge + light node, DASer sampling to head, `blob.Get` via the light node, epoch
   change while the light node follows, tampered header rejected. Scripted in e2e.

App hashes (added after the milestones): light header v2 exposes `attested` and the block's
attestation (height, app hash), which validators check against their own state before voting.
A header's `AppHash` must match its block's attestation when the block attests its parent; other
headers' app hashes can be checked against a later attesting header.

## Out of scope (for now)
- Fraud proofs / BEFP for bad encoding (unchanged celestia-node behaviour applies).
- `DataRootInclusionProof` (Blobstream) RPC.
