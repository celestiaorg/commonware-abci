//! The application body of a producer block: a timestamp and an ordered list of transactions.
//!
//! Every validator produces its own chain of these blocks (Multimmit's producer chains). Marshal
//! delivers finalized blocks of all chains in one deterministic order, and the executor groups
//! them into ABCI blocks (see [`crate::executor`]).

use crate::config::{MAX_REGISTRY_TX_SIZE, MAX_REGISTRY_TXS, RegistryTx};
use bytes::{BufMut, Bytes};
use commonware_codec::{Buf, EncodeSize, Error, RangeCfg, Read, ReadExt as _, Write, varint::UInt};
use commonware_consensus::multimmit::types::TransactionBlock;
use commonware_cryptography::{Digestible, Hasher as _, Sha256, sha256::Digest};

/// Hash namespace of body digests.
const BODY_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_BODY";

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
        10 + 5 + self.max_txs * 5 + self.max_bytes + 5 + MAX_REGISTRY_TXS * MAX_REGISTRY_TX_SIZE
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
}

impl Body {
    pub fn tx_bytes(&self) -> usize {
        self.txs.iter().map(|t| t.len()).sum()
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
    }
}

impl EncodeSize for Body {
    fn encode_size(&self) -> usize {
        UInt(self.timestamp_ms).encode_size()
            + UInt(self.txs.len() as u64).encode_size()
            + self.txs.iter().map(|t| t.encode_size()).sum::<usize>()
            + self.registry.encode_size()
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
        Ok(Self {
            timestamp_ms,
            txs,
            registry,
        })
    }
}

impl Digestible for Body {
    type Digest = Digest;

    fn digest(&self) -> Digest {
        let mut b = Vec::with_capacity(self.encode_size());
        self.write(&mut b);
        Sha256::hash(&[BODY_NAMESPACE, &b])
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
        };
        assert!(Body::read_cfg(&mut too_many.encode(), &limits).is_err());
    }
}
