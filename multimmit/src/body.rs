//! The application body of a producer block: a timestamp, an ordered list of transactions and
//! attestations of executed ABCI blocks.
//!
//! Every validator produces its own chain of these blocks (Multimmit's producer chains). Marshal
//! delivers finalized blocks of all chains in one deterministic order, and the executor groups
//! them into ABCI blocks (see [`crate::executor`]).

use crate::config::{MAX_REGISTRY_TX_SIZE, MAX_REGISTRY_TXS, RegistryTx};
use bytes::{BufMut, Bytes};
use commonware_codec::{Buf, EncodeSize, Error, RangeCfg, Read, ReadExt as _, Write, varint::UInt};
use commonware_consensus::multimmit::types::TransactionBlock;
use commonware_cryptography::{Digestible, Hasher as _, Sha256, sha256::Digest};

/// Hash namespace of body digests (first bytes of [`Body::light_bytes`]).
const BODY_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_BODY";
/// Version of [`Body::light_bytes`].
pub const LIGHT_BODY_VERSION: u8 = 1;
/// Attestations per body.
pub const MAX_ATTESTATIONS: usize = 16;
/// Largest data root / app hash in an attestation.
const MAX_HASH: usize = 64;

/// A producer's statement about an ABCI block it executed. Validators check it against their own
/// execution before voting for the producer block (see [`crate::app`]), so a finalized producer
/// block certifies it: this is how light clients learn certified data roots and app hashes
/// (docs/multimmit-celestia-plan.md).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    /// ABCI height.
    pub height: i64,
    pub block_hash: [u8; 32],
    pub parent_hash: [u8; 32],
    pub time_ms: u64,
    pub square_size: u64,
    pub data_root: Bytes,
    /// App hash before executing the block (the CometBFT header's `AppHash`).
    pub app_hash: Bytes,
}

impl Attestation {
    /// Fixed big-endian layout shared with light clients:
    /// `height i64 | block_hash | parent_hash | time_ms u64 | square_size u64 | len u32, data_root
    /// | len u32, app_hash`.
    pub fn write_light(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(&self.height.to_be_bytes());
        b.extend_from_slice(&self.block_hash);
        b.extend_from_slice(&self.parent_hash);
        b.extend_from_slice(&self.time_ms.to_be_bytes());
        b.extend_from_slice(&self.square_size.to_be_bytes());
        b.extend_from_slice(&(self.data_root.len() as u32).to_be_bytes());
        b.extend_from_slice(&self.data_root);
        b.extend_from_slice(&(self.app_hash.len() as u32).to_be_bytes());
        b.extend_from_slice(&self.app_hash);
    }
}

impl Write for Attestation {
    fn write(&self, buf: &mut impl BufMut) {
        let mut b = Vec::new();
        self.write_light(&mut b);
        buf.put_slice(&b);
    }
}

impl EncodeSize for Attestation {
    fn encode_size(&self) -> usize {
        8 + 32 + 32 + 8 + 8 + 4 + self.data_root.len() + 4 + self.app_hash.len()
    }
}

impl Read for Attestation {
    type Cfg = ();

    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        fn hash(buf: &mut impl Buf) -> Result<Bytes, Error> {
            let n = u32::read(buf)? as usize;
            if n > MAX_HASH || buf.remaining() < n {
                return Err(Error::Invalid("Attestation", "hash length"));
            }
            Ok(buf.copy_to_bytes(n))
        }
        Ok(Self {
            height: i64::read(buf)?,
            block_hash: <[u8; 32]>::read(buf)?,
            parent_hash: <[u8; 32]>::read(buf)?,
            time_ms: u64::read(buf)?,
            square_size: u64::read(buf)?,
            data_root: hash(buf)?,
            app_hash: hash(buf)?,
        })
    }
}

/// Bounds applied when decoding bodies received from peers.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_txs: usize,
    pub max_tx_bytes: usize,
    /// Total transaction bytes per body.
    pub max_bytes: usize,
}

impl Limits {
    /// Largest encoded body.
    pub const fn max_body_bytes(&self) -> usize {
        10 + 5
            + self.max_txs * 5
            + self.max_bytes
            + 5
            + MAX_REGISTRY_TXS * MAX_REGISTRY_TX_SIZE
            + 5
            + MAX_ATTESTATIONS * (8 + 32 + 32 + 8 + 8 + 4 + MAX_HASH + 4 + MAX_HASH)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Body {
    /// Producer's wall clock (unix milliseconds) when the block was built. Validators refuse to
    /// DA-vote for blocks too far in the future, and ABCI block time is derived from it.
    pub timestamp_ms: u64,
    /// Transactions, in the order the producer accepted them.
    pub txs: Vec<Bytes>,
    /// Consensus registry transactions (node-key bindings, observers), applied in stream order.
    pub registry: Vec<RegistryTx>,
    /// Attestations of executed ABCI blocks, by increasing height.
    pub attestations: Vec<Attestation>,
}

impl Body {
    pub fn tx_bytes(&self) -> usize {
        self.txs.iter().map(|t| t.len()).sum()
    }

    /// What the body digest covers, with transactions and registry transactions digested, so a
    /// light client can check attestations without the transactions:
    ///
    /// ```text
    /// "_COMMONWARE_ABCI_MULTIMMIT_BODY" | version u8 (1) | timestamp_ms u64 | txs_digest [32]
    /// | registry_digest [32] | n u32 | n x attestation (Attestation::write_light)
    /// ```
    pub fn light_bytes(&self) -> Vec<u8> {
        let mut txs = Vec::new();
        UInt(self.txs.len() as u64).write(&mut txs);
        for tx in &self.txs {
            tx.write(&mut txs);
        }
        let mut registry = Vec::new();
        self.registry.write(&mut registry);
        let mut b = Vec::with_capacity(128 + self.attestations.len() * 200);
        b.extend_from_slice(BODY_NAMESPACE);
        b.push(LIGHT_BODY_VERSION);
        b.extend_from_slice(&self.timestamp_ms.to_be_bytes());
        b.extend_from_slice(Sha256::hash(&[&txs]).as_ref());
        b.extend_from_slice(Sha256::hash(&[&registry]).as_ref());
        b.extend_from_slice(&(self.attestations.len() as u32).to_be_bytes());
        for a in &self.attestations {
            a.write_light(&mut b);
        }
        b
    }
}

impl Write for Body {
    fn write(&self, buf: &mut impl BufMut) {
        UInt(self.timestamp_ms).write(buf);
        UInt(self.txs.len() as u64).write(buf);
        for tx in &self.txs {
            tx.write(buf);
        }
        self.registry.write(buf);
        self.attestations.write(buf);
    }
}

impl EncodeSize for Body {
    fn encode_size(&self) -> usize {
        UInt(self.timestamp_ms).encode_size()
            + UInt(self.txs.len() as u64).encode_size()
            + self.txs.iter().map(|t| t.encode_size()).sum::<usize>()
            + self.registry.encode_size()
            + self.attestations.encode_size()
    }
}

impl Read for Body {
    type Cfg = Limits;

    fn read_cfg(buf: &mut impl Buf, limits: &Limits) -> Result<Self, Error> {
        let timestamp_ms: u64 = UInt::read(buf)?.into();
        let n: u64 = UInt::read(buf)?.into();
        if n as usize > limits.max_txs {
            return Err(Error::Invalid("Body", "too many transactions"));
        }
        let mut txs = Vec::with_capacity(n as usize);
        let mut total = 0usize;
        for _ in 0..n {
            let tx = Bytes::read_cfg(buf, &RangeCfg::new(1..=limits.max_tx_bytes))?;
            total += tx.len();
            if total > limits.max_bytes {
                return Err(Error::Invalid("Body", "too many transaction bytes"));
            }
            txs.push(tx);
        }
        let registry =
            Vec::<RegistryTx>::read_cfg(buf, &(RangeCfg::new(0..=MAX_REGISTRY_TXS), ()))?;
        let attestations =
            Vec::<Attestation>::read_cfg(buf, &(RangeCfg::new(0..=MAX_ATTESTATIONS), ()))?;
        if attestations.windows(2).any(|w| w[0].height >= w[1].height) {
            return Err(Error::Invalid(
                "Body",
                "attestations not by increasing height",
            ));
        }
        Ok(Self {
            timestamp_ms,
            txs,
            registry,
            attestations,
        })
    }
}

impl Digestible for Body {
    type Digest = Digest;

    fn digest(&self) -> Digest {
        Sha256::hash(&[&self.light_bytes()])
    }
}

/// A producer block as consensus and marshal see it.
pub type Block = TransactionBlock<Sha256, Body>;

#[cfg(test)]
mod tests {
    use super::*;
    use commonware_codec::Encode as _;

    #[test]
    fn body_roundtrip_and_bounds() {
        let limits = Limits {
            max_txs: 4,
            max_tx_bytes: 8,
            max_bytes: 32,
        };
        let body = Body {
            timestamp_ms: 1_700_000_000_123,
            txs: vec![Bytes::from_static(b"a"), Bytes::from_static(b"bcdefgh")],
            registry: Vec::new(),
            attestations: Vec::new(),
        };
        let enc = body.encode();
        assert!(enc.len() <= limits.max_body_bytes());
        let dec = Body::read_cfg(&mut enc.clone(), &limits).unwrap();
        assert_eq!(dec, body);
        assert_eq!(dec.digest(), body.digest());
        let too_many = Body {
            timestamp_ms: 0,
            txs: vec![Bytes::from_static(b"x"); 5],
            registry: Vec::new(),
            attestations: Vec::new(),
        };
        assert!(Body::read_cfg(&mut too_many.encode(), &limits).is_err());
    }

    fn att(height: i64) -> Attestation {
        Attestation {
            height,
            block_hash: [height as u8; 32],
            parent_hash: [height as u8 ^ 0xff; 32],
            time_ms: 1_700_000_000_000 + height as u64,
            square_size: 4,
            data_root: Bytes::from(vec![7u8; 32]),
            app_hash: Bytes::from(vec![9u8; 32]),
        }
    }

    #[test]
    fn attestations_roundtrip_and_light_digest() {
        let limits = Limits {
            max_txs: 4,
            max_tx_bytes: 8,
            max_bytes: 32,
        };
        let body = Body {
            timestamp_ms: 5,
            txs: vec![Bytes::from_static(b"tx")],
            registry: Vec::new(),
            attestations: vec![att(10), att(11)],
        };
        let enc = body.encode();
        assert!(enc.len() <= limits.max_body_bytes());
        let dec = Body::read_cfg(&mut enc.clone(), &limits).unwrap();
        assert_eq!(dec, body);
        // The digest is the light body's sha256: what light clients check.
        let light = body.light_bytes();
        assert_eq!(body.digest(), Sha256::hash(&[&light]));
        assert!(light.starts_with(BODY_NAMESPACE));
        assert_eq!(light[BODY_NAMESPACE.len()], LIGHT_BODY_VERSION);
        // The light body commits to every attestation field and to the transactions.
        let mut other = body.clone();
        other.attestations[1].app_hash = Bytes::from(vec![8u8; 32]);
        assert_ne!(other.digest(), body.digest());
        let mut other = body.clone();
        other.txs[0] = Bytes::from_static(b"tX");
        assert_ne!(other.digest(), body.digest());
        // Heights must increase.
        let mut unordered = body.clone();
        unordered.attestations = vec![att(11), att(10)];
        assert!(Body::read_cfg(&mut unordered.encode(), &limits).is_err());
        let mut too_many = body;
        too_many.attestations = (0..=MAX_ATTESTATIONS as i64).map(att).collect();
        assert!(Body::read_cfg(&mut too_many.encode(), &limits).is_err());
    }
}
