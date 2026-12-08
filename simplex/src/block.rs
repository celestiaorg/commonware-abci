//! Block format ordered by simplex.
//!
//! A block is an opaque, ordered list of ABCI transactions plus the metadata needed to build the
//! ABCI `FinalizeBlock` request (height, time, proposer) and an optional [`Attestation`].
//!
//! # Attestations
//!
//! ABCI execution happens only after finalization, so a block cannot commit to the state *it*
//! produces. Instead, like CometBFT's `LastCommit` + `AppHash` header fields, the proposer embeds
//! the finalization certificate and resulting app hash of the latest block it has executed:
//!
//! - every validator checks the app hash against its own state before voting, so a proposer that
//!   diverged cannot get its block notarized and a node that diverged stops voting;
//! - once the block is finalized, a node whose own app hash disagrees with the attested one knows
//!   it has diverged from the canonical chain and halts;
//! - the certificate's signer set becomes the app's `decided_last_commit` (rewards, liveness
//!   tracking/slashing), identical on every node because it is part of the block.
//!
//! # Other consensus payload
//!
//! - `evidence`: double-signing evidence ([`Evidence`]), passed to the app as `misbehavior`.
//! - `registry`: consensus registry transactions ([`RegistryTx`]: node-key bindings, observers).
//! - `transition`: in the first block of each epoch, the [`Transition`] certificate: the epoch's
//!   configuration (stake-weighted validator set + registry) and the app hash after the previous
//!   epoch's last block, signed by more than 2/3 of the previous epoch's stake. State-syncing
//!   nodes and light clients follow validator-set changes epoch by epoch from genesis with it.
//! - `view`: the simplex view the block was proposed in (for exact infraction heights).
//!
//! Simplex only agrees on the block's SHA-256 digest; blocks themselves are disseminated (and
//! backfilled) by marshal.

use bytes::{BufMut, Bytes};
use commonware_codec::{
    Buf, Encode as _, EncodeSize, Error, FixedSize, MaxEncodeSize, RangeCfg, Read, ReadExt, Write,
    varint::UInt,
};
use commonware_consensus::{Heightable, simplex::types::Finalization, types::Height};
use commonware_cryptography::{Digestible, Hasher, Sha256, sha256::Digest};

pub use crate::config::MAX_VALIDATORS;
use crate::{
    config::{MAX_REGISTRY_TX_SIZE, MAX_REGISTRY_TXS, RegistryTx},
    evidence::{Included, MAX_EVIDENCE, MAX_INCLUDED_SIZE},
    transition::{MAX_TRANSITION_SIZE, Transition},
};
use commonware_abci::DataCommitment;

/// ed25519 certificates (patched for stake weights and separate signing keys, see `vendor/`).
pub type Scheme = commonware_consensus::simplex::scheme::ed25519::Scheme;

/// Maximum number of transactions in a block.
pub const MAX_TXS: usize = 500;
/// Maximum size of a single transaction (celestia-app's `MaxTxSize`: blob transactions).
pub const MAX_TX_BYTES: usize = 8 * 1024 * 1024;
/// Maximum total transaction bytes in a block (soft limit enforced by the proposer/verifier;
/// the app's consensus param `block.max_bytes` applies too). celestia-app's default is 32 MiB.
pub const MAX_BLOCK_BYTES: usize = 32 * 1024 * 1024;
/// Maximum data root length.
pub const MAX_DATA_ROOT: usize = 64;
/// Version of [`Block::header_bytes`].
pub const LIGHT_HEADER_VERSION: u8 = 2;
/// Maximum app hash length.
pub const MAX_APP_HASH: usize = 64;

/// A single participant's finalize signature (on the attested proposal).
pub type Vote = commonware_cryptography::certificate::Attestation<Scheme>;

/// A finalized, executed ancestor: its finalization certificate and the app hash it produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    /// Consensus height of the attested block.
    pub height: Height,
    /// App hash after executing the attested block.
    pub app_hash: Bytes,
    /// Finalization certificate of the attested block.
    pub finalization: Finalization<Scheme, Digest>,
    /// Finalize votes the proposer received after the certificate was formed. A certificate
    /// only needs > 2/3 of the stake, so without these, validators whose votes arrive a little
    /// later would be recorded as absent in `decided_last_commit` (and jailed for downtime).
    pub late_votes: Vec<Vote>,
}

impl Attestation {
    /// Every participant that signed the attested block (certificate + late votes).
    pub fn signers(&self) -> impl Iterator<Item = u32> + '_ {
        self.finalization
            .certificate
            .signers
            .iter()
            .map(|p| p.get())
            .chain(self.late_votes.iter().map(|v| v.signer.get()))
    }
}

impl Write for Attestation {
    fn write(&self, buf: &mut impl BufMut) {
        self.height.write(buf);
        self.app_hash.write(buf);
        self.finalization.write(buf);
        self.late_votes.write(buf);
    }
}

impl EncodeSize for Attestation {
    fn encode_size(&self) -> usize {
        self.height.encode_size()
            + self.app_hash.encode_size()
            + self.finalization.encode_size()
            + self.late_votes.encode_size()
    }
}

impl Read for Attestation {
    type Cfg = ();

    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        Ok(Self {
            height: Height::read(buf)?,
            app_hash: Bytes::read_cfg(buf, &RangeCfg::new(0..=MAX_APP_HASH))?,
            finalization: Finalization::read_cfg(buf, &MAX_VALIDATORS)?,
            late_votes: Vec::<Vote>::read_cfg(buf, &(RangeCfg::new(0..=MAX_VALIDATORS), ()))?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    /// Digest of the parent block.
    pub parent: Digest,
    /// Consensus height (0 = genesis). ABCI height = `initial_height - 1 + height`.
    pub height: Height,
    /// Proposer's wall clock (unix milliseconds) at proposal time.
    pub timestamp: u64,
    /// Simplex view the block was proposed in (0 for genesis).
    pub view: u64,
    /// ed25519 public key of the proposer (all zeros for genesis).
    pub proposer: [u8; 32],
    /// Opaque ABCI transactions.
    pub txs: Vec<Bytes>,
    /// Highest attested height on this chain (carried forward from the parent if this block
    /// carries no attestation).
    pub attested: Height,
    /// Optional attestation of an executed ancestor above `parent.attested`.
    pub attestation: Option<Attestation>,
    /// Double-signing evidence with infraction heights.
    pub evidence: Vec<Included>,
    /// Consensus registry transactions.
    pub registry: Vec<RegistryTx>,
    /// Epoch transition certificate (only in the first block of an epoch after epoch 0).
    pub transition: Option<Transition>,
    /// The application's commitment to `txs` from `PrepareProposal` (celestia-app's data square),
    /// passed back to `ProcessProposal`.
    pub data: Option<DataCommitment>,

    /// Cached digest (not encoded).
    digest: Digest,
}

impl Block {
    pub fn new(
        parent: Digest,
        height: Height,
        timestamp: u64,
        proposer: [u8; 32],
        txs: Vec<Bytes>,
        attested: Height,
        attestation: Option<Attestation>,
    ) -> Self {
        Self::with_payload(
            parent,
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
            0,
            Vec::new(),
            Vec::new(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_payload(
        parent: Digest,
        height: Height,
        timestamp: u64,
        proposer: [u8; 32],
        txs: Vec<Bytes>,
        attested: Height,
        attestation: Option<Attestation>,
        view: u64,
        evidence: Vec<Included>,
        registry: Vec<RegistryTx>,
        transition: Option<Transition>,
    ) -> Self {
        let mut block = Self {
            parent,
            height,
            timestamp,
            view,
            proposer,
            txs,
            attested,
            attestation,
            evidence,
            registry,
            transition,
            data: None,
            digest: Digest::from([0u8; 32]),
        };
        block.digest = block.compute_digest();
        block
    }

    /// Attach the application's data commitment (recomputes the digest).
    pub fn with_data(mut self, data: Option<DataCommitment>) -> Self {
        if data.is_some() {
            self.data = data;
            self.digest = self.compute_digest();
        }
        self
    }

    /// Genesis block, bound to the chain's genesis file.
    pub fn genesis(genesis_file_hash: [u8; 32], genesis_time_ms: u64) -> Self {
        Self::new(
            Digest::from(genesis_file_hash),
            Height::zero(),
            genesis_time_ms,
            [0; 32],
            Vec::new(),
            Height::zero(),
            None,
        )
    }

    pub fn tx_bytes(&self) -> usize {
        self.txs.iter().map(Bytes::len).sum()
    }
}

impl Write for Block {
    fn write(&self, buf: &mut impl BufMut) {
        self.write_fields(buf, false);
    }
}

impl Block {
    /// The block's fields in encoding order; `header` replaces `txs` by [`Block::txs_digest`].
    fn write_fields(&self, buf: &mut impl BufMut, header: bool) {
        self.parent.write(buf);
        self.height.write(buf);
        UInt(self.timestamp).write(buf);
        UInt(self.view).write(buf);
        self.proposer.write(buf);
        if header {
            self.txs_digest().write(buf);
        } else {
            self.txs.write(buf);
        }
        self.attested.write(buf);
        self.attestation.write(buf);
        self.evidence.write(buf);
        self.registry.write(buf);
        self.transition.write(buf);
        match &self.data {
            None => 0u8.write(buf),
            Some(d) => {
                1u8.write(buf);
                UInt(d.square_size).write(buf);
                d.data_root.write(buf);
            }
        }
    }

    /// `sha256` of the encoded transactions.
    pub fn txs_digest(&self) -> Digest {
        Sha256::hash(&[&self.txs.encode()])
    }

    /// `sha256` of the parts of the block light clients don't need: attestation, evidence and
    /// registry transactions.
    pub fn body_digest(&self) -> Digest {
        let mut b = Vec::new();
        self.attested.write(&mut b);
        self.attestation.write(&mut b);
        self.evidence.write(&mut b);
        self.registry.write(&mut b);
        Sha256::hash(&[&b])
    }

    /// The light header: what finalization certificates sign (the block digest is
    /// `sha256(header_bytes)`). A fixed, versioned layout that light clients (celestia-node's
    /// Commonware verifier, written in Go) parse without the Commonware codec; integers are
    /// big-endian, `len` prefixes are u32:
    ///
    /// ```text
    /// version u8 (= 1) | parent [32] | height u64 | timestamp_ms u64 | view u64 | proposer [32]
    /// | txs_digest [32] | body_digest [32]
    /// | attested u64 | attestation: 0u8 | 1u8 height u64, len, app_hash
    /// | data: 0u8 | 1u8 square_size u64, len, data_root
    /// | transition: 0u8 | 1u8 epoch u64, height u64, block [32], len, app_hash,
    ///                       len, epoch_config (Commonware encoding), n u32, n x (key [32], sig [64])
    /// ```
    pub fn header_bytes(&self) -> Vec<u8> {
        fn bytes(b: &mut Vec<u8>, v: &[u8]) {
            b.extend_from_slice(&(v.len() as u32).to_be_bytes());
            b.extend_from_slice(v);
        }
        let mut b = Vec::with_capacity(256);
        b.push(LIGHT_HEADER_VERSION);
        b.extend_from_slice(self.parent.as_ref());
        b.extend_from_slice(&self.height.get().to_be_bytes());
        b.extend_from_slice(&self.timestamp.to_be_bytes());
        b.extend_from_slice(&self.view.to_be_bytes());
        b.extend_from_slice(&self.proposer);
        b.extend_from_slice(self.txs_digest().as_ref());
        b.extend_from_slice(self.body_digest().as_ref());
        // The attestation's claim, in the clear: validators only vote for a block after checking
        // that executing `height` gave them `app_hash`, so a certified block certifies this state
        // root for light clients (`body_digest` covers the attestation's certificate and votes).
        b.extend_from_slice(&self.attested.get().to_be_bytes());
        match &self.attestation {
            None => b.push(0),
            Some(a) => {
                b.push(1);
                b.extend_from_slice(&a.height.get().to_be_bytes());
                bytes(&mut b, &a.app_hash);
            }
        }
        match &self.data {
            None => b.push(0),
            Some(d) => {
                b.push(1);
                b.extend_from_slice(&d.square_size.to_be_bytes());
                bytes(&mut b, &d.data_root);
            }
        }
        match &self.transition {
            None => b.push(0),
            Some(t) => {
                b.push(1);
                b.extend_from_slice(&t.epoch.to_be_bytes());
                b.extend_from_slice(&t.height.to_be_bytes());
                b.extend_from_slice(t.block.as_ref());
                bytes(&mut b, &t.app_hash);
                bytes(&mut b, &t.config.encode());
                b.extend_from_slice(&(t.signatures.len() as u32).to_be_bytes());
                for (k, sig) in &t.signatures {
                    b.extend_from_slice(k);
                    b.extend_from_slice(sig.as_ref());
                }
            }
        }
        b
    }

    fn compute_digest(&self) -> Digest {
        Sha256::hash(&[&self.header_bytes()])
    }
}

impl EncodeSize for Block {
    fn encode_size(&self) -> usize {
        self.parent.encode_size()
            + self.height.encode_size()
            + UInt(self.timestamp).encode_size()
            + UInt(self.view).encode_size()
            + self.proposer.encode_size()
            + self.txs.encode_size()
            + self.attested.encode_size()
            + self.attestation.encode_size()
            + self.evidence.encode_size()
            + self.registry.encode_size()
            + self.transition.encode_size()
            + 1
            + self.data.as_ref().map_or(0, |d| {
                UInt(d.square_size).encode_size() + d.data_root.encode_size()
            })
    }
}

impl Read for Block {
    type Cfg = ();

    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let parent = Digest::read(buf)?;
        let height = Height::read(buf)?;
        let timestamp = UInt::read(buf)?.into();
        let view = UInt::read(buf)?.into();
        let proposer = <[u8; 32]>::read(buf)?;
        let txs = Vec::<Bytes>::read_cfg(
            buf,
            &(RangeCfg::new(0..=MAX_TXS), RangeCfg::new(0..=MAX_TX_BYTES)),
        )?;
        let attested = Height::read(buf)?;
        let attestation = Option::<Attestation>::read_cfg(buf, &())?;
        let evidence = Vec::<Included>::read_cfg(buf, &(RangeCfg::new(0..=MAX_EVIDENCE), ()))?;
        let registry =
            Vec::<RegistryTx>::read_cfg(buf, &(RangeCfg::new(0..=MAX_REGISTRY_TXS), ()))?;
        let transition = Option::<Transition>::read_cfg(buf, &())?;
        let data = match u8::read(buf)? {
            0 => None,
            1 => Some(DataCommitment {
                square_size: UInt::read(buf)?.into(),
                data_root: Bytes::read_cfg(buf, &RangeCfg::new(1..=MAX_DATA_ROOT))?,
            }),
            _ => return Err(Error::Invalid("Block", "data commitment")),
        };
        Ok(Self::with_payload(
            parent,
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
            view,
            evidence,
            registry,
            transition,
        )
        .with_data(data))
    }
}

impl Digestible for Block {
    type Digest = Digest;

    fn digest(&self) -> Digest {
        self.digest
    }
}

impl Heightable for Block {
    fn height(&self) -> Height {
        self.height
    }
}

impl commonware_consensus::Block for Block {
    fn parent(&self) -> Digest {
        self.parent
    }
}

impl commonware_consensus::BoundedBlock for Block {
    fn max_encode_size(_: &()) -> usize {
        Digest::SIZE
            + Height::MAX_ENCODE_SIZE
            + UInt::<u64>::MAX_ENCODE_SIZE
            + UInt::<u64>::MAX_ENCODE_SIZE
            + 32
            + UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_TXS * UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_BLOCK_BYTES.max(MAX_TX_BYTES)
            + Height::MAX_ENCODE_SIZE
            + 1
            + Height::MAX_ENCODE_SIZE
            + UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_APP_HASH
            + Finalization::<Scheme, Digest>::max_encode_size(MAX_VALIDATORS as u32)
            + 5
            + MAX_VALIDATORS * (5 + 64)
            + 5
            + MAX_EVIDENCE * MAX_INCLUDED_SIZE
            + 5
            + MAX_REGISTRY_TXS * MAX_REGISTRY_TX_SIZE
            + 1
            + MAX_TRANSITION_SIZE
            + 1
            + UInt::<u64>::MAX_ENCODE_SIZE
            + UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_DATA_ROOT
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use commonware_codec::{DecodeExt, Encode};
    use commonware_consensus::{
        simplex::types::{Finalize, Proposal},
        types::{Epoch, Round, View},
    };
    use commonware_cryptography::{Signer as _, ed25519};
    use commonware_parallel::Sequential;
    use commonware_utils::{non_empty, ordered::Set};

    #[test]
    fn roundtrip_with_attestation() {
        let keys: Vec<_> = (0..4u64).map(ed25519::PrivateKey::from_seed).collect();
        let participants = Set::from_iter_dedup(keys.iter().map(|k| k.public_key()));
        let schemes: Vec<_> = keys
            .iter()
            .map(|k| Scheme::signer(b"ns", participants.clone(), k.clone()).unwrap())
            .collect();
        let proposal = Proposal::new(
            Round::new(Epoch::zero(), View::new(3)),
            View::new(2),
            Sha256::hash(&[b"b"]),
        );
        let finalizes: Vec<_> = schemes[..3]
            .iter()
            .map(|s| Finalize::sign(s, proposal.clone()).unwrap())
            .collect();
        let finalization =
            Finalization::from_finalizes(&schemes[0], non_empty![@finalizes.iter()], &Sequential)
                .unwrap();
        let b = Block::new(
            Sha256::hash(&[b"p"]),
            Height::new(7),
            1_700_000_000_000,
            [9; 32],
            vec![Bytes::from_static(b"tx1"), Bytes::from_static(b"tx2")],
            Height::new(6),
            Some(Attestation {
                height: Height::new(6),
                app_hash: Bytes::from_static(&[7; 32]),
                finalization,
                late_votes: vec![
                    Finalize::sign(&schemes[3], proposal.clone())
                        .unwrap()
                        .attestation,
                ],
            }),
        );
        let dec = Block::decode(b.encode()).unwrap();
        assert_eq!(b, dec);
        assert_eq!(b.digest(), dec.digest());
        let signers: Vec<_> = dec
            .attestation
            .unwrap()
            .finalization
            .certificate
            .signers
            .iter()
            .collect();
        assert_eq!(signers.len(), 3);
        assert_eq!(dec_signers(&b), vec![0, 1, 2, 3]);
    }

    fn dec_signers(b: &Block) -> Vec<u32> {
        let mut s: Vec<u32> = b.attestation.as_ref().unwrap().signers().collect();
        s.sort();
        s
    }

    /// Stake-weighted quorums (vendored patch): 2 of 4 signers suffice if they hold > 2/3 of the
    /// stake; 3 of 4 do not if they hold less. Participants are network keys while votes are
    /// signed with separate consensus keys.
    #[test]
    fn weighted_quorum_with_separate_signing_keys() {
        let node: Vec<_> = (0..4u64)
            .map(|i| ed25519::PrivateKey::from_seed(100 + i))
            .collect();
        let cons: Vec<_> = (0..4u64).map(ed25519::PrivateKey::from_seed).collect();
        let mut pairs: Vec<_> = node
            .iter()
            .zip(&cons)
            .zip([300u64, 300, 100, 100])
            .map(|((n, c), w)| (n.public_key(), c.clone(), w))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let participants = Set::from_iter_dedup(pairs.iter().map(|p| p.0.clone()));
        let signing: Vec<_> = pairs.iter().map(|p| p.1.public_key()).collect();
        let weights: Vec<_> = pairs.iter().map(|p| p.2).collect();
        let schemes: Vec<_> = pairs
            .iter()
            .map(|p| {
                Scheme::with_signing_keys(
                    b"ns",
                    participants.clone(),
                    signing.clone(),
                    Some(p.1.clone()),
                )
                .with_weights(weights.clone())
            })
            .collect();
        let proposal = Proposal::new(
            Round::new(Epoch::zero(), View::new(3)),
            View::new(2),
            Sha256::hash(&[b"b"]),
        );
        let heavy: Vec<_> = (0..4).filter(|i| weights[*i] == 300).collect();
        let light: Vec<_> = (0..4).filter(|i| weights[*i] == 100).collect();
        let sign = |idx: &[usize]| -> Vec<Finalize<Scheme, Digest>> {
            idx.iter()
                .map(|i| Finalize::sign(&schemes[*i], proposal.clone()).unwrap())
                .collect()
        };
        // 300 + 300 = 600 of 800 (> 2/3): certificate from only 2 of 4 participants.
        let two = sign(&heavy);
        let fin = Finalization::from_finalizes(&schemes[0], non_empty![@two.iter()], &Sequential)
            .expect("2 heavy signers hold > 2/3 of the stake");
        let mut rng = commonware_utils::test_rng();
        assert!(fin.verify(&mut rng, &schemes[light[0]], &Sequential));
        // 300 + 100 + 100 = 500 of 800 (< 2/3): 3 of 4 participants are not enough.
        let three = sign(&[heavy[0], light[0], light[1]]);
        assert!(
            Finalization::from_finalizes(&schemes[0], non_empty![@three.iter()], &Sequential)
                .is_err()
        );
        // Unweighted, the same 3 signers form a quorum (count-based N3f1, unchanged default).
        let unweighted =
            Scheme::with_signing_keys(b"ns", participants.clone(), signing.clone(), None);
        assert!(
            Finalization::from_finalizes(&unweighted, non_empty![@three.iter()], &Sequential)
                .is_ok()
        );
        // Votes signed with a network key instead of the registered consensus key are rejected.
        let impostor = Scheme::with_signing_keys(
            b"ns",
            participants.clone(),
            pairs.iter().map(|p| p.0.clone()).collect(),
            Some(node[0].clone()),
        );
        let forged = Finalize::sign(&impostor, proposal.clone()).unwrap();
        assert!(!forged.verify(&mut rng, &schemes[0], &Sequential));
    }
}
