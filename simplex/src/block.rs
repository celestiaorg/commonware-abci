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
//! Simplex only agrees on the block's SHA-256 digest; blocks themselves are disseminated (and
//! backfilled) by marshal.

use bytes::{BufMut, Bytes};
use commonware_codec::{
    Buf, Encode as _, EncodeSize, Error, FixedSize, MaxEncodeSize, RangeCfg, Read, ReadExt, Write,
    varint::UInt,
};
use commonware_consensus::{Heightable, simplex::types::Finalization, types::Height};
use commonware_cryptography::{Digestible, Hasher, Sha256, sha256::Digest};

pub type Scheme = commonware_consensus::simplex::scheme::ed25519::Scheme;

/// Maximum number of transactions in a block.
pub const MAX_TXS: usize = 500;
/// Maximum size of a single transaction.
pub const MAX_TX_BYTES: usize = 16 * 1024;
/// Maximum total transaction bytes in a block (soft limit enforced by the proposer/verifier).
pub const MAX_BLOCK_BYTES: usize = 4 * 1024 * 1024;
/// Maximum validator set size (bounds certificate decoding).
pub const MAX_VALIDATORS: usize = 1024;
/// Maximum app hash length.
pub const MAX_APP_HASH: usize = 64;

/// A finalized, executed ancestor: its finalization certificate and the app hash it produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    /// Consensus height of the attested block.
    pub height: Height,
    /// App hash after executing the attested block.
    pub app_hash: Bytes,
    /// Finalization certificate of the attested block.
    pub finalization: Finalization<Scheme, Digest>,
}

impl Write for Attestation {
    fn write(&self, buf: &mut impl BufMut) {
        self.height.write(buf);
        self.app_hash.write(buf);
        self.finalization.write(buf);
    }
}

impl EncodeSize for Attestation {
    fn encode_size(&self) -> usize {
        self.height.encode_size() + self.app_hash.encode_size() + self.finalization.encode_size()
    }
}

impl Read for Attestation {
    type Cfg = ();

    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        Ok(Self {
            height: Height::read(buf)?,
            app_hash: Bytes::read_cfg(buf, &RangeCfg::new(0..=MAX_APP_HASH))?,
            finalization: Finalization::read_cfg(buf, &MAX_VALIDATORS)?,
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
    /// ed25519 public key of the proposer (all zeros for genesis).
    pub proposer: [u8; 32],
    /// Opaque ABCI transactions.
    pub txs: Vec<Bytes>,
    /// Highest attested height on this chain (carried forward from the parent if this block
    /// carries no attestation).
    pub attested: Height,
    /// Optional attestation of an executed ancestor above `parent.attested`.
    pub attestation: Option<Attestation>,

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
        let mut block = Self {
            parent,
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
            digest: Digest::from([0u8; 32]),
        };
        block.digest = Sha256::hash(&[&block.encode()]);
        block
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
        self.parent.write(buf);
        self.height.write(buf);
        UInt(self.timestamp).write(buf);
        self.proposer.write(buf);
        self.txs.write(buf);
        self.attested.write(buf);
        self.attestation.write(buf);
    }
}

impl EncodeSize for Block {
    fn encode_size(&self) -> usize {
        self.parent.encode_size()
            + self.height.encode_size()
            + UInt(self.timestamp).encode_size()
            + self.proposer.encode_size()
            + self.txs.encode_size()
            + self.attested.encode_size()
            + self.attestation.encode_size()
    }
}

impl Read for Block {
    type Cfg = ();

    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let parent = Digest::read(buf)?;
        let height = Height::read(buf)?;
        let timestamp = UInt::read(buf)?.into();
        let proposer = <[u8; 32]>::read(buf)?;
        let txs = Vec::<Bytes>::read_cfg(
            buf,
            &(RangeCfg::new(0..=MAX_TXS), RangeCfg::new(0..=MAX_TX_BYTES)),
        )?;
        let attested = Height::read(buf)?;
        let attestation = Option::<Attestation>::read_cfg(buf, &())?;
        Ok(Self::new(
            parent,
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
        ))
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
            + 32
            + UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_TXS * (UInt::<u32>::MAX_ENCODE_SIZE + MAX_TX_BYTES)
            + Height::MAX_ENCODE_SIZE
            + 1
            + Height::MAX_ENCODE_SIZE
            + UInt::<u32>::MAX_ENCODE_SIZE
            + MAX_APP_HASH
            + Finalization::<Scheme, Digest>::max_encode_size(MAX_VALIDATORS as u32)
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
    }
}
