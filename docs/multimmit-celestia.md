# celestia-app and celestia-node on abci-multimmit

`abci-multimmit` runs celestia-app (blobs, data squares) and serves celestia-node bridge and light
nodes, with light nodes verifying Commonware Multimmit finality instead of Tendermint commits. This
page explains how; [celestia-node.md](celestia-node.md) explains how to run it.

## Execution

Multimmit has no proposer per ABCI block: every validator runs a producer chain, a leader's L-QC
finalizes a prefix of every chain, and every node seals the same batches of finalized producer
blocks into ABCI blocks. So every node runs celestia-app's `PrepareProposal` on a sealed batch
itself (`Driver::prepare_sealed`): it builds the data square and drops what doesn't fit. Then
`ProcessProposal` and `FinalizeBlock` run as usual. `PrepareProposal` is deterministic
(celestia-app's `ProcessProposal` rebuilds the square on every node), so every node computes the
same data root. Producer blocks and transactions may be 8 MiB.

## Attestations

Nothing Multimmit signs mentions ABCI blocks, so producers **attest** the ABCI blocks they
executed. A producer block's body carries one entry per height executed since the producer's
previous attestation (at most 16):

```text
height i64 | block_hash [32] | parent_hash [32] | time_ms u64 | square_size u64
| len u32, data_root | len u32, app_hash        (app hash *before* the block: the header's AppHash)
```

Before validating a producer block (`Automaton::verify`), a validator waits until it has executed
every attested height (at most 256 ahead of its own execution) and compares each entry with its
own block store. A mismatch makes the block invalid: no DA vote, never placed.

**Why that certifies the entry.** Multimmit DA-votes only blocks of an *eligible run*, and a
block becomes eligible only once `verify` returned true. A final producer block carries a DA
certificate of `n − 2f` DA votes (or is an ancestor of one on the same chain), so at least
`n − 3f ≥ 2f + 1` honest validators compared its attestations with their own execution.
Execution is deterministic, so one honest checker is enough: a final block's attestation is the
chain's actual block hash, parent, time, data root and app hash.

This also catches **state divergence**, which went unnoticed on Multimmit before: a node whose
execution differs rejects every honest producer's blocks (logged as `attestation differs from our
execution`), and a diverged producer's blocks never get DA certificates.

**Body digest.** A producer header commits to `sha256(light body)`:

```text
"_COMMONWARE_ABCI_MULTIMMIT_BODY" | version u8 (1) | timestamp_ms u64 | txs_digest [32]
| registry_digest [32] | n u32 | n x attestation
```

So a light client checks an attestation without downloading the body's transactions.

## Proofs

Each node records (in its metadata store):

- every **L-QC** the engine verifies (`Activity::Proven`), expanded into explicit votes, each
  re-verified over the exact bytes a light client will check;
- every finalized producer block's header, its child, and the first block attesting each ABCI
  height;
- which producer blocks each L-QC covers: for each chain, block `k` of the leader's proposal (the
  anchor at `k = 0`, then `payloads[k-1]`) for every `k` up to the smallest position any vote
  gives that chain.

The proof for ABCI height `h` (`abci-multimmit --grpc` serves it through celestia-core's
`BlockAPI`, the same API `abci-simplex` serves):

```text
kind u8 (2) | version u8 (1) | epoch u64 | view u64 | chain u32 | k u32 | len, vote namespace
| len, leader block | n u32 | n x (consensus key [32], len, vote body, signature [64])
| m u32 | m x (len, producer header)        F (block k of the proposal) down to A
| len, A's light body | entry u32           index of h's attestation in it
| transition: 0                              reserved
```

A height is announced (`SubscribeNewHeights`, `Status`, latest block) only once its proof
exists, a few producer blocks after execution. `Commit.Signatures` carries the L-QC's vote
signatures.

**Why block `k` is final.** Multimmit derives a chain's final position from an L-QC as the
highest position at least `3f + 1` votes reach (`final_rank`). An L-QC has `n − f ≥ 4f + 1`
votes, all at or above their smallest position, so block `k` is at or below the final tip that
L-QC yields: it is final. `A` is its ancestor on the same chain, so it is final too.

## Verification (celestia-node fork, `header/commonware/multimmit.go`)

`Validate()` for a Multimmit proof (kind byte 2):

1. the leader block parses and its round matches the proof;
2. every vote parses, is for this leader (round and `sha256(leader block)`), and its ed25519
   signature over `uvarint(len(ns)) ‖ ns ‖ body` verifies, with `ns` ending in `_VOTE`; signers
   are distinct members of `ValidatorSet` (the L-QC epoch's committee, equal votes), at least
   `n − f` of them, `f = ⌊(n − 1)/5⌋`;
3. `k` ≤ every counted vote's position for the chain and ≤ the proposal's length; `F` = anchor or
   `payloads[k-1]`; the headers link `F` down to `A` by parent digest and height, on the proof's
   chain and epoch; `A`'s body digest is `sha256(light body)`;
4. the attestation for `h` matches the header: `Commit.BlockID.Hash`, `LastBlockID.Hash`,
   `Time`, `DataHash` and `AppHash`.

The header's `AppHash` is certified directly, so `VerifyCommonwareAppHash` (needed on simplex)
isn't needed here.

`Verify(trusted, untrusted)`:

- same L-QC epoch: same validator set, and `n − f` of the trusted set voted;
- another epoch: more than 1/3 of the trusted set must be among the untrusted L-QC's voters
  (Tendermint's trusting rule, by count since votes are equal); a soft failure otherwise.

A header's validator set is the committee of the epoch whose L-QC finalized it. L-QCs trail
execution, so the last few ABCI heights of epoch `e` are finalized by epoch `e + 1`'s committee,
and the set in the headers changes a few heights before the epoch's first height.

## Tests

- `core/multimmit_live_test.go` (celestia-node fork; `CW_MM_CORE`, `CW_MM_LIGHT`): validates
  every header from 1 to the tip, verifies adjacent headers across epochs and one skip, and
  rejects tampering with the data hash, app hash, time, height, parent, proof view, `k`, vote
  namespace, leader block, a vote signature, a vote body or the attestation, and dropping votes
  below `n − f`.
- `scripts/da-light.py` on an `ENGINE=multimmit APP=celestia` devnet: blobs of 3 KB to 1 MB
  through the light node (header verified, data root and app hash attested, sampled,
  `blob.GetAll`), and a validator-set change followed by the light node.
- `multimmit/src/body.rs`: attestation encoding, light-body digest, ordering and bounds.

## Limitations

- **Epoch changes use the trusting rule.** A light node accepts a new epoch's committee when
  more than 1/3 of the previous committee voted the new epoch's L-QC. If more than 2/3 of the
  committee changes in one epoch, that check fails softly and the light node can't follow.
  Simplex uses transition certificates instead; the proof's `transition` field is reserved for
  them.
- **Proof size.** A proof carries the whole L-QC: `n − f` vote bodies (each with a position and
  an extension per chain) and signatures, plus the leader block, so it grows with n².
- **Header-chain walk.** If the attesting block isn't covered by an L-QC directly, the proof
  walks its descendants (up to 1024) to one that is. On the devnet every attesting block was
  covered directly, so only the one-header case ran live.
- **Fresh nodes.** A node serves proofs only for what it recorded itself; a node restored from a
  data copy serves heights from its restart on.
