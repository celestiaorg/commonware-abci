//! Block format ordered by simplex.
//!
//! A block is an opaque, ordered list of ABCI transactions plus the minimal metadata needed to
//! build the ABCI `FinalizeBlock` request (height, time, proposer). Simplex only agrees on the
//! block's SHA-256 digest; blocks themselves are disseminated (and backfilled) by marshal.

use bytes::{BufMut, Bytes};
use commonware_codec::{
    Buf, EncodeSize, Error, FixedSize, MaxEncodeSize, RangeCfg, Read, ReadExt, Write, varint::UInt,
};
use commonware_consensus::{Heightable, types::Height};
use commonware_cryptography::{Digestible, Hasher, Sha256, sha256::Digest};

/// Maximum number of transactions in a block.
pub const MAX_TXS: usize = 500;
/// Maximum size of a single transaction.
pub const MAX_TX_BYTES: usize = 16 * 1024;
/// Maximum total transaction bytes in a block (soft limit enforced by the proposer/verifier).
pub const MAX_BLOCK_BYTES: usize = 4 * 1024 * 1024;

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
    ) -> Self {
        let mut block = Self {
            parent,
            height,
            timestamp,
            proposer,
            txs,
            digest: Digest::from([0u8; 32]),
        };
        block.digest = block.compute_digest();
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
        )
    }

    fn compute_digest(&self) -> Digest {
        let mut buf = Vec::with_capacity(self.encode_size());
        self.write(&mut buf);
        Sha256::hash(&[&buf])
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
    }
}

impl EncodeSize for Block {
    fn encode_size(&self) -> usize {
        self.parent.encode_size()
            + self.height.encode_size()
            + UInt(self.timestamp).encode_size()
            + self.proposer.encode_size()
            + self.txs.encode_size()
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
        Ok(Self::new(parent, height, timestamp, proposer, txs))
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use commonware_codec::{DecodeExt, Encode};

    #[test]
    fn roundtrip() {
        let b = Block::new(
            Sha256::hash(&[b"p"]),
            Height::new(7),
            1_700_000_000_000,
            [9; 32],
            vec![Bytes::from_static(b"tx1"), Bytes::from_static(b"tx2")],
        );
        let enc = b.encode();
        let dec = Block::decode(enc).unwrap();
        assert_eq!(b, dec);
        assert_eq!(b.digest(), dec.digest());
    }
}
