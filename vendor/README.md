# Vendored Commonware crates

`commonware-cryptography` and `commonware-consensus` **2026.11.0**, copied from crates.io, with one
small patch ([`weighted-quorum.patch`](weighted-quorum.patch), 3 files). The workspace
`Cargo.toml` swaps them in with `[patch.crates-io]`. The other Commonware crates come from
crates.io unchanged.

## What the patch adds

1. **Stake-weighted quorums.** `certificate::Scheme::has_quorum(signers)` is a new trait method.
   Its default implementation is the original count-based `Faults` quorum. The ed25519 scheme
   overrides it when weights are set (`Scheme::with_weights`): a certificate then needs signers
   holding **more than 2/3 of the total weight**. For equal weights this is the same as `N3f1`.
   The method is used in three places:
   - certificate assembly and verification (`ed25519/certificate/mod.rs`),
   - simplex's batcher, when it decides it can build a notarization, nullification or
     finalization (`simplex/actors/batcher/verifier.rs`).
2. **Separate signing keys.** `Scheme::with_signing_keys(namespace, participants, signing_keys,
   key)`. Simplex requires a vote's p2p sender to be the participant that signed it, which is
   why the Commonware examples use one key for both. With this patch, participants are
   identified by their network keys but sign with separate consensus keys, aligned by index.
   Commonware's BLS multisig scheme already does the same thing with its `BiMap`.

Defaults are unchanged. Without weights or signing keys, behaviour is the same as upstream.

## Verified

The patched crates pass the upstream suites:
- `commonware-cryptography` `ed25519::certificate`: 26 passed.
- `commonware-consensus` `simplex::`: 892 passed.

Run them outside this workspace with `--features mocks`.

Liveness heuristics stay count-based: skip-timeout activity tracking and `SkipBudget`. They are
not part of safety.
