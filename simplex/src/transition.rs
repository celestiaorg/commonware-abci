//! Epoch transitions.
//!
//! # Boundaries
//!
//! [`AlignedEpocher`] ends every epoch at a block whose ABCI height is a multiple of the epoch
//! length (epoch 0 also contains the genesis block). Nodes run the SDK with `snapshot-interval =
//! epoch_length`, so every application snapshot is taken exactly at the end of an epoch.
//!
//! # Configuration of the next epoch
//!
//! The configuration of epoch `e + 1` (validators with power, consensus registry) is the state
//! *after executing the last block of epoch `e`*, so every validator-set change made in epoch `e`
//! takes effect in epoch `e + 1`. Execution happens after finalization, so no block of epoch `e`
//! can commit to that state. Instead, after executing the last block, every validator of epoch `e`
//! signs a [`Statement`] - the new epoch, the last block's digest, the resulting app hash and the
//! next configuration - and the first block of epoch `e + 1` must carry a [`Transition`]: the
//! configuration plus signatures from validators holding more than 2/3 of epoch `e`'s stake.
//! Validators check it against their own state before voting.
//!
//! A transition is a self-contained proof: anyone who knows epoch `e`'s validator set can verify
//! epoch `e + 1`'s, and the app hash of the snapshot taken at the boundary. State sync therefore
//! starts from the genesis validator set (derived from genesis.json) and hops forward, without a
//! trusted block hash.

use crate::config::{EpochConfig, Key, MAX_VALIDATORS, to_public};
use bytes::{BufMut, Bytes};
use commonware_codec::{
    Buf, Encode as _, EncodeSize, Error, FixedSize as _, RangeCfg, Read, ReadExt, Write,
};
use commonware_consensus::types::{Epoch, EpochInfo, Epocher, Height};
use commonware_cryptography::{
    Hasher as _, Sha256, Signer as _, Verifier as _, ed25519, sha256::Digest,
};
use std::collections::BTreeSet;

const TRANSITION_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_SIMPLEX_TRANSITION_";
const MAX_APP_HASH: usize = 64;

// ---------------------------------------------------------------------------------------------
// Epocher
// ---------------------------------------------------------------------------------------------

/// Fixed-length epochs whose last blocks have ABCI heights that are multiples of the length.
///
/// With `initial_height = 1` (ABCI height = consensus height): epoch 0 is `[0, len]` (genesis
/// plus `len` blocks) and epoch `e > 0` is `[e * len + 1, (e + 1) * len]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlignedEpocher {
    len: u64,
    /// Consensus height of the last block of epoch 0 (in `1..=len`).
    first_end: u64,
}

impl AlignedEpocher {
    /// `offset` is the ABCI height of consensus height 0 (`initial_height - 1`).
    pub fn new(len: u64, offset: i64) -> Self {
        assert!(len >= 2, "epoch length must be at least 2");
        let rem = offset.rem_euclid(len as i64) as u64;
        let first_end = if rem == 0 { len } else { len - rem };
        Self { len, first_end }
    }

    fn bounds(&self, epoch: Epoch) -> Option<(Height, Height)> {
        let e = epoch.get();
        let last = self.first_end.checked_add(e.checked_mul(self.len)?)?;
        let first = if e == 0 { 0 } else { last - self.len + 1 };
        Some((Height::new(first), Height::new(last)))
    }
}

impl Epocher for AlignedEpocher {
    fn containing(&self, height: Height) -> Option<EpochInfo> {
        let h = height.get();
        let e = if h <= self.first_end {
            0
        } else {
            (h - self.first_end - 1) / self.len + 1
        };
        let epoch = Epoch::new(e);
        let (first, last) = self.bounds(epoch)?;
        Some(EpochInfo::new(epoch, height, first, last))
    }

    fn first(&self, epoch: Epoch) -> Option<Height> {
        self.bounds(epoch).map(|(f, _)| f)
    }

    fn last(&self, epoch: Epoch) -> Option<Height> {
        self.bounds(epoch).map(|(_, l)| l)
    }
}

// ---------------------------------------------------------------------------------------------
// Statements and certificates
// ---------------------------------------------------------------------------------------------

/// What the validators of `epoch - 1` sign after executing its last block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    /// The epoch being entered.
    pub epoch: u64,
    /// Consensus height of the last block of `epoch - 1`.
    pub height: u64,
    /// Digest of that block.
    pub block: Digest,
    /// App hash after executing it.
    pub app_hash: Bytes,
    /// Digest of the configuration of `epoch`.
    pub config: Digest,
}

pub fn config_digest(config: &EpochConfig) -> Digest {
    Sha256::hash(&[&config.encode()])
}

fn namespace(chain_id: &str) -> Vec<u8> {
    commonware_utils::union(TRANSITION_NAMESPACE, chain_id.as_bytes())
}

impl Statement {
    fn payload(&self) -> Vec<u8> {
        let mut b = Vec::new();
        self.epoch.write(&mut b);
        self.height.write(&mut b);
        self.block.write(&mut b);
        self.app_hash.write(&mut b);
        self.config.write(&mut b);
        b
    }

    pub fn sign(&self, chain_id: &str, key: &ed25519::PrivateKey) -> ed25519::Signature {
        key.sign(&namespace(chain_id), &self.payload())
    }

    pub fn verify(&self, chain_id: &str, signer: &Key, sig: &ed25519::Signature) -> bool {
        to_public(signer).is_ok_and(|pk| pk.verify(&namespace(chain_id), &self.payload(), sig))
    }
}

/// Proof of an epoch transition: carried by the first block of `epoch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transition {
    pub epoch: u64,
    pub height: u64,
    pub block: Digest,
    pub app_hash: Bytes,
    pub config: EpochConfig,
    /// Signatures of validators of `epoch - 1` (consensus key, signature), sorted by key.
    pub signatures: Vec<(Key, ed25519::Signature)>,
}

impl Transition {
    pub fn statement(&self) -> Statement {
        Statement {
            epoch: self.epoch,
            height: self.height,
            block: self.block,
            app_hash: self.app_hash.clone(),
            config: config_digest(&self.config),
        }
    }

    /// Stake of `prev` that signed (only valid, distinct signatures of `prev`'s validators).
    pub fn signed_power(&self, chain_id: &str, prev: &EpochConfig) -> u64 {
        let statement = self.statement();
        let mut seen = BTreeSet::new();
        let mut power = 0;
        for (key, sig) in &self.signatures {
            let Some((_, p)) = prev.validators.iter().find(|(k, _)| k == key) else {
                continue;
            };
            if seen.insert(*key) && statement.verify(chain_id, key, sig) {
                power += p;
            }
        }
        power
    }

    /// Verify the certificate with the previous epoch's configuration: every signature must be
    /// valid, from a distinct validator of `prev`, and together hold more than 2/3 of its stake.
    pub fn verify(&self, chain_id: &str, prev: &EpochConfig) -> bool {
        let total: u64 = prev.validators.iter().map(|(_, p)| p).sum();
        let distinct: BTreeSet<_> = self.signatures.iter().map(|(k, _)| k).collect();
        distinct.len() == self.signatures.len()
            && self.signatures.iter().all(|(k, s)| {
                prev.validators.iter().any(|(v, _)| v == k)
                    && self.statement().verify(chain_id, k, s)
            })
            && has_quorum(self.signed_power(chain_id, prev), total)
    }
}

pub fn has_quorum(signed: u64, total: u64) -> bool {
    total > 0 && 3 * (signed as u128) > 2 * (total as u128)
}

impl Write for Transition {
    fn write(&self, buf: &mut impl BufMut) {
        self.epoch.write(buf);
        self.height.write(buf);
        self.block.write(buf);
        self.app_hash.write(buf);
        self.config.write(buf);
        (self.signatures.len() as u32).write(buf);
        for (k, s) in &self.signatures {
            k.write(buf);
            s.write(buf);
        }
    }
}

impl EncodeSize for Transition {
    fn encode_size(&self) -> usize {
        8 + 8
            + self.block.encode_size()
            + self.app_hash.encode_size()
            + self.config.encode_size()
            + 4
            + self.signatures.len() * (32 + ed25519::Signature::SIZE)
    }
}

impl Read for Transition {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let epoch = u64::read(buf)?;
        let height = u64::read(buf)?;
        let block = Digest::read(buf)?;
        let app_hash = Bytes::read_cfg(buf, &RangeCfg::new(0..=MAX_APP_HASH))?;
        let config = EpochConfig::read_cfg(buf, &())?;
        let n = u32::read(buf)? as usize;
        if n > MAX_VALIDATORS {
            return Err(Error::Invalid("Transition", "too many signatures"));
        }
        let mut signatures = Vec::with_capacity(n);
        for _ in 0..n {
            signatures.push((<[u8; 32]>::read(buf)?, ed25519::Signature::read(buf)?));
        }
        Ok(Self {
            epoch,
            height,
            block,
            app_hash,
            config,
            signatures,
        })
    }
}

/// Upper bound on an encoded transition.
pub const MAX_TRANSITION_SIZE: usize = 8
    + 8
    + 32
    + 5
    + MAX_APP_HASH
    + crate::config::MAX_EPOCH_CONFIG_SIZE
    + 4
    + MAX_VALIDATORS * (32 + 64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Registry, key_bytes};
    use commonware_codec::DecodeExt as _;

    #[test]
    fn aligned_epocher() {
        let e = AlignedEpocher::new(20, 0);
        assert_eq!(e.first(Epoch::zero()), Some(Height::new(0)));
        assert_eq!(e.last(Epoch::zero()), Some(Height::new(20)));
        assert_eq!(e.first(Epoch::new(1)), Some(Height::new(21)));
        assert_eq!(e.last(Epoch::new(1)), Some(Height::new(40)));
        for h in 0..200u64 {
            let info = e.containing(Height::new(h)).unwrap();
            assert!(info.first() <= Height::new(h) && Height::new(h) <= info.last());
            assert_eq!(e.last(info.epoch()), Some(info.last()));
        }
        // initial_height = 8 (offset 7): last blocks at ABCI heights 20, 40, ...
        let e = AlignedEpocher::new(20, 7);
        assert_eq!(e.last(Epoch::zero()), Some(Height::new(13)));
        assert_eq!(e.last(Epoch::new(1)), Some(Height::new(33)));
        assert_eq!(
            e.containing(Height::new(14)).unwrap().epoch(),
            Epoch::new(1)
        );
    }

    #[test]
    fn transition_quorum_and_codec() {
        let keys: Vec<_> = (0..4u64).map(ed25519::PrivateKey::from_seed).collect();
        let mut prev = EpochConfig {
            validators: keys
                .iter()
                .zip([300u64, 300, 100, 100])
                .map(|(k, p)| (key_bytes(&k.public_key()), p))
                .collect(),
            registry: Registry::default(),
        };
        prev.validators.sort();
        let power = |k: &ed25519::PrivateKey| {
            prev.validators
                .iter()
                .find(|(v, _)| *v == key_bytes(&k.public_key()))
                .unwrap()
                .1
        };
        let mut t = Transition {
            epoch: 3,
            height: 60,
            block: Sha256::hash(&[b"b"]),
            app_hash: Bytes::from_static(&[1; 32]),
            config: prev.clone(),
            signatures: Vec::new(),
        };
        let sign = |t: &Transition, k: &ed25519::PrivateKey| {
            (key_bytes(&k.public_key()), t.statement().sign("c", k))
        };
        let heavy: Vec<_> = keys.iter().filter(|k| power(k) == 300).collect();
        let light: Vec<_> = keys.iter().filter(|k| power(k) == 100).collect();
        t.signatures = vec![sign(&t, heavy[0]), sign(&t, light[0]), sign(&t, light[1])];
        assert!(!t.verify("c", &prev), "500 of 800 is not > 2/3");
        t.signatures = vec![sign(&t, heavy[0]), sign(&t, heavy[1])];
        assert!(t.verify("c", &prev), "600 of 800 is > 2/3");
        assert!(!t.verify("other-chain", &prev));
        let dec = Transition::decode(t.encode()).unwrap();
        assert_eq!(dec, t);
        let mut forged = t.clone();
        forged.app_hash = Bytes::from_static(&[2; 32]);
        assert!(!forged.verify("c", &prev));
        let mut dup = t.clone();
        dup.signatures.push(dup.signatures[0].clone());
        assert!(!dup.verify("c", &prev));
    }
}
