# celestia-node on Commonware engines

celestia-node bridge and light nodes run against a celestia-app chain finalized by
`abci-simplex` or `abci-multimmit`, with **light nodes verifying Commonware finality** (simplex
finalization certificates, or Multimmit L-QCs) and sampling data squares as usual. This needs the [`commonware` branch of celestia-node](https://github.com/Ferret-san/celestia-node/tree/commonware) (based on
v0.36.0, which pins celestia-app v11.0.0). Design and wire formats are in
[celestia-node-plan.md](celestia-node-plan.md) (simplex) and
[multimmit-celestia.md](multimmit-celestia.md) (Multimmit).

## Run it

```sh
# celestia-node with Commonware header verification
git clone -b commonware https://github.com/Ferret-san/celestia-node ../celestia-node
(cd ../celestia-node && go build -o build/celestia ./cmd/celestia)

scripts/build-celestia-app.sh && cargo build --release
APP=celestia scripts/devnet.sh start           # node0 serves BlockAPI on 127.0.0.1:9098
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh start
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh status
#   bridge: head 637, DAS sampled 637 of 637
#   light: head 637, DAS sampled 637 of 637
python3 scripts/da-light.py                     # blobs + a validator-set change, checked on the light node
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh stop
APP=celestia scripts/devnet.sh stop
```

`celestia-node.sh` uses a custom network (`CELESTIA_CUSTOM=simplex-devnet-1:<hash of block 1>`)
and runs:

- a **bridge**: `celestia bridge start --core.ip 127.0.0.1 --core.port 9090
  --core.commonware 127.0.0.1:9098`. Blocks come through celestia-app's gRPC port (celestia-app
  proxies celestia-core's BlockAPI to `rpc.grpc_laddr`, where `abci-simplex --grpc` listens);
  `--core.commonware` is where the bridge fetches each height's Commonware proof.
- a **light node** that syncs headers from the bridge over libp2p (`127.0.0.1:2121`), verifies
  them, samples every square and serves `blob.GetAll` with share proofs.

`APP=celestia scripts/devnet.sh` sets up node *i* with the app's gRPC on `9090+10i`,
`rpc.grpc_laddr = tcp://127.0.0.1:9098+10i` and `abci-simplex --grpc 127.0.0.1:9098+10i`
(`abci-multimmit --grpc` with `ENGINE=multimmit`).

### On Multimmit

The same scripts, with a Multimmit devnet (at least 6 validators):

```sh
(cd multimmit && cargo build --release)
ENGINE=multimmit APP=celestia N=6 F=1 STAKES=100,100,100,100,100,100 scripts/devnet.sh start
sleep 20                                        # let the first L-QCs land
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh start
CELESTIA=../celestia-node/build/celestia scripts/celestia-node.sh status
#   bridge: head 60, DAS sampled 60 of 60
#   light: head 60, DAS sampled 60 of 60
python3 scripts/da-light.py                     # detects Multimmit from the node's version
(cd ../celestia-node && CW_MM_CORE=127.0.0.1:9090 CW_MM_LIGHT=127.0.0.1:9098 \
  go test ./core -run TestMultimmitLive -v -count=1)
```

The bridge's head trails the chain by a few heights: a height is served once a final producer
block attests it and an L-QC covers that block. How headers are certified differs from simplex:
see [multimmit-celestia.md](multimmit-celestia.md).

## What is checked (`scripts/da-light.py`)

- PayForBlobs of 3 KB, 200 KB + 50 KB and 1 MB: the light node's header at each height carries a
  Commonware proof, the chain's data root, and the chain's app hash, certified by the block's
  attestation of the previous height; DAS samples through it with no failures;
  `blob.GetAll` on the light node returns the exact blob bytes (squares 4, 32, 64).
- A delegation changes the validator set at the next epoch: the light node accepts the epoch's
  first header (new set, certified by the transition certificate of the previous epoch's
  validators) and keeps sampling.

In the celestia-node fork:

- `go test ./header -run Commonware`: 45 recorded devnet headers (2 epoch transitions) validate
  and chain; a self-consistent header signed by a forged validator set passes `Validate` but is
  rejected by `Verify`; forged and under-signed transition certificates are rejected; a header
  without its proof is rejected; app hashes verify against attesting headers and forged ones
  don't.
- `CW_CORE=127.0.0.1:9090 CW_LIGHT=127.0.0.1:9098 go test ./core -run TestCommonwareLive`: every
  header of a live devnet (hundreds of heights, 20 epoch transitions) is built with the bridge's
  real fetcher and constructor, round-trips the wire format, validates and chains; tampering with
  the data hash, time, parent, a signature, the signer set, the proof's view or header bytes, the
  app hash, or the height is rejected; every attestation certifies the app hash of the header it
  covers (60 of 61 headers on a fresh devnet: all blocks attest their parent).
- celestia-node's existing `header`, `core` and `nodebuilder/core` suites pass unchanged
  (Tendermint chains are verified exactly as before).

## Trust model

A light node trusts the header at height 1 (its hash is the custom network's genesis hash), like
any celestia light node trusts its genesis or a trusted hash. From there:

- Each header's commit carries the simplex finalization certificate's ed25519 signatures. They are
  over simplex's finalize vote for the block digest, `sha256(light header)`; the light header binds
  the height, time, parent, proposer and **data root**. Signers must hold more than 2/3 of the
  epoch's voting power.
- **App hashes.** Simplex finalizes a block before executing it, so a block can't commit to the
  state after its parent when it is proposed. Blocks instead carry an *attestation* ("executing
  height k gave app hash X"), and validators only vote for a block after checking the attested
  app hash against their own state. The light header exposes the attestation, so a certified
  block certifies that state root. When a block attests its parent (every block on the devnet,
  after the first), the header's `AppHash` must equal it, or `Validate` rejects the header.
  Otherwise `VerifyCommonwareAppHash(target, attester)` checks a header's `AppHash` against a
  later header that attests it, and `ExtendedHeader.CommonwareAppHash()` returns the certified
  (height, app hash) of any verified header.
- **Blocks without their own certificate.** Simplex can finalize a block through a descendant's
  certificate (its own finalize votes never reached a quorum). Its proof (version 3) carries that
  certificate plus the light headers from the certified block down to it, each the parent of the
  previous by digest, so the certificate covers the whole chain. Version 1 is a block with its own
  certificate; 2 is the Multimmit proof kind.
- Validator sets change only between epochs, through transition certificates signed by more than
  2/3 of the previous epoch's power. `NextValidatorsHash` (not certified) is never trusted.
- Skipping verification (non-adjacent headers in a later epoch) uses Tendermint's trusting rule:
  more than 1/3 of the trusted set's power must have signed; otherwise the syncer falls back to
  sequential verification.

## Limitations

- **Fork.** Header verification lives on a celestia-node branch; stock celestia-node rejects these
  headers (they are not Tendermint commits).
- **App hash lag.** A header's `AppHash` is certified by its own block only when that block
  attests its parent. If execution falls behind, the attestation covers an older height, and the
  header's `AppHash` is certified later, by the block that attests it
  (`VerifyCommonwareAppHash`).
- **Backfilled heights.** A node serves a height's proof from finalization certificates it stored
  while running. A node that caught up by backfill (joined late, or restarted) has none for the
  heights it backfilled and can't serve them, so point the bridge at a node that ran through
  them ([devnet-deploy.md](devnet-deploy.md#lessons-read-before-changing-the-setup)).
- **Multimmit.** Epoch changes use the trusting rule rather than transition certificates, and
  proofs carry a whole L-QC; see [multimmit-celestia.md](multimmit-celestia.md#limitations).
- **Blobstream.** `DataRootInclusionProof` is not served.
