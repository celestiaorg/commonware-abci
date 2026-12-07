//! Double-signing evidence.
//!
//! Simplex detects a validator that signs two different notarizes (or finalizes) in the same view,
//! or both a nullify and a finalize, and reports it as [`Activity`]. [`EvidencePool`] captures
//! these reports; proposers embed pending evidence in blocks, validators verify it (signatures
//! against the offender's epoch keys) before voting, and once the block is finalized every node
//! passes it to the application as ABCI `misbehavior` (`DUPLICATE_VOTE`). The Cosmos SDK's
//! x/evidence then slashes, jails and tombstones the offender, and the resulting validator-set
//! change removes it from consensus at the next epoch.

use crate::block::Scheme;
use bytes::BufMut;
use commonware_actor::Feedback;
use commonware_codec::{Buf, EncodeSize, Error, Read, ReadExt, Write};
use commonware_consensus::{
    Epochable, Reporter, Viewable,
    simplex::types::{
        Activity, Attributable, ConflictingFinalize, ConflictingNotarize, NullifyFinalize,
    },
};
use commonware_cryptography::sha256::Digest;
use commonware_parallel::Sequential;
use rand_core::CryptoRng;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use tracing::warn;

/// Maximum pieces of evidence per block.
pub const MAX_EVIDENCE: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Evidence {
    ConflictingNotarize(ConflictingNotarize<Scheme, Digest>),
    ConflictingFinalize(ConflictingFinalize<Scheme, Digest>),
    NullifyFinalize(NullifyFinalize<Scheme, Digest>),
}

/// Unique identity of a fault: (epoch, view, signer index, kind).
pub type EvidenceKey = (u64, u64, u32, u8);

impl Evidence {
    pub fn from_activity(activity: &Activity<Scheme, Digest>) -> Option<Self> {
        match activity {
            Activity::ConflictingNotarize(e) => Some(Self::ConflictingNotarize(e.clone())),
            Activity::ConflictingFinalize(e) => Some(Self::ConflictingFinalize(e.clone())),
            Activity::NullifyFinalize(e) => Some(Self::NullifyFinalize(e.clone())),
            _ => None,
        }
    }

    fn tag(&self) -> u8 {
        match self {
            Self::ConflictingNotarize(_) => 0,
            Self::ConflictingFinalize(_) => 1,
            Self::NullifyFinalize(_) => 2,
        }
    }

    pub fn epoch(&self) -> u64 {
        match self {
            Self::ConflictingNotarize(e) => e.epoch().get(),
            Self::ConflictingFinalize(e) => e.epoch().get(),
            Self::NullifyFinalize(e) => e.epoch().get(),
        }
    }

    pub fn view(&self) -> u64 {
        match self {
            Self::ConflictingNotarize(e) => e.view().get(),
            Self::ConflictingFinalize(e) => e.view().get(),
            Self::NullifyFinalize(e) => e.view().get(),
        }
    }

    /// Index of the offender in its epoch's participant set.
    pub fn signer(&self) -> u32 {
        match self {
            Self::ConflictingNotarize(e) => e.signer().get(),
            Self::ConflictingFinalize(e) => e.signer().get(),
            Self::NullifyFinalize(e) => e.signer().get(),
        }
    }

    pub fn key(&self) -> EvidenceKey {
        (self.epoch(), self.view(), self.signer(), self.tag())
    }

    /// Verify both signatures with the scheme of the evidence's epoch.
    pub fn verify<R: CryptoRng>(&self, rng: &mut R, scheme: &Scheme) -> bool {
        match self {
            Self::ConflictingNotarize(e) => e.verify(rng, scheme, &Sequential),
            Self::ConflictingFinalize(e) => e.verify(rng, scheme, &Sequential),
            Self::NullifyFinalize(e) => e.verify(rng, scheme, &Sequential),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::ConflictingNotarize(_) => "conflicting_notarize",
            Self::ConflictingFinalize(_) => "conflicting_finalize",
            Self::NullifyFinalize(_) => "nullify_finalize",
        }
    }
}

impl Write for Evidence {
    fn write(&self, buf: &mut impl BufMut) {
        self.tag().write(buf);
        match self {
            Self::ConflictingNotarize(e) => e.write(buf),
            Self::ConflictingFinalize(e) => e.write(buf),
            Self::NullifyFinalize(e) => e.write(buf),
        }
    }
}

impl EncodeSize for Evidence {
    fn encode_size(&self) -> usize {
        1 + match self {
            Self::ConflictingNotarize(e) => e.encode_size(),
            Self::ConflictingFinalize(e) => e.encode_size(),
            Self::NullifyFinalize(e) => e.encode_size(),
        }
    }
}

impl Read for Evidence {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        match u8::read(buf)? {
            0 => Ok(Self::ConflictingNotarize(ConflictingNotarize::read(buf)?)),
            1 => Ok(Self::ConflictingFinalize(ConflictingFinalize::read(buf)?)),
            2 => Ok(Self::NullifyFinalize(NullifyFinalize::read(buf)?)),
            t => Err(Error::InvalidEnum(t)),
        }
    }
}

/// Upper bound on the encoded size of one piece of evidence (two signed votes).
pub const MAX_EVIDENCE_SIZE: usize = 1 + 2 * (8 + 8 + 8 + 32 + 4 + 64) + 64;

/// Evidence as included in a block, with the consensus height of the double-signed vote.
///
/// The height is the one a block proposed in the offending view had (or would have had) on the
/// canonical chain: one above the closest ancestor proposed in an earlier `(epoch, view)`. The
/// proposer computes it from the block's ancestry and validators recompute it before voting, so
/// the application receives the exact infraction height (`Misbehavior.height`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Included {
    pub evidence: Evidence,
    pub height: commonware_consensus::types::Height,
}

impl Write for Included {
    fn write(&self, buf: &mut impl BufMut) {
        self.evidence.write(buf);
        self.height.write(buf);
    }
}

impl EncodeSize for Included {
    fn encode_size(&self) -> usize {
        self.evidence.encode_size() + self.height.encode_size()
    }
}

impl Read for Included {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        Ok(Self {
            evidence: Evidence::read(buf)?,
            height: commonware_consensus::types::Height::read(buf)?,
        })
    }
}

/// Upper bound on the encoded size of one [`Included`].
pub const MAX_INCLUDED_SIZE: usize = MAX_EVIDENCE_SIZE + 10;

/// Rounds of finalize votes kept for late-vote inclusion.
const MAX_VOTE_ROUNDS: usize = 256;

#[derive(Default)]
struct PoolInner {
    pending: BTreeMap<EvidenceKey, Evidence>,
    committed: BTreeSet<EvidenceKey>,
    /// Finalize votes by (epoch, view, payload): signer -> vote.
    finalizes: BTreeMap<(u64, u64, Digest), BTreeMap<u32, crate::block::Vote>>,
}

/// Evidence observed locally and not yet committed, plus recent finalize votes. Also the
/// simplex [`Reporter`] that feeds it.
#[derive(Clone, Default)]
pub struct EvidencePool {
    inner: Arc<Mutex<PoolInner>>,
}

impl EvidencePool {
    pub fn add(&self, evidence: Evidence) {
        let mut inner = self.inner.lock().unwrap();
        let key = evidence.key();
        if inner.committed.contains(&key) || inner.pending.contains_key(&key) {
            return;
        }
        warn!(
            epoch = evidence.epoch(),
            view = evidence.view(),
            signer = evidence.signer(),
            kind = evidence.kind(),
            "observed double-signing evidence"
        );
        inner.pending.insert(key, evidence);
    }

    /// Pending evidence from `min_epoch` onwards (older evidence is dropped).
    pub fn pending(&self, min_epoch: u64, limit: usize) -> Vec<Evidence> {
        let mut inner = self.inner.lock().unwrap();
        inner.pending.retain(|k, _| k.0 >= min_epoch);
        inner.pending.values().take(limit).cloned().collect()
    }

    fn record_finalize(&self, f: &commonware_consensus::simplex::types::Finalize<Scheme, Digest>) {
        let mut inner = self.inner.lock().unwrap();
        let key = (f.epoch().get(), f.view().get(), f.proposal.payload);
        inner
            .finalizes
            .entry(key)
            .or_default()
            .insert(f.attestation.signer.get(), f.attestation.clone());
        while inner.finalizes.len() > MAX_VOTE_ROUNDS {
            inner.finalizes.pop_first();
        }
    }

    /// Finalize votes received for `proposal` (unverified; callers filter and verify).
    pub fn finalize_votes(
        &self,
        proposal: &commonware_consensus::simplex::types::Proposal<Digest>,
    ) -> Vec<crate::block::Vote> {
        let key = (
            proposal.round.epoch().get(),
            proposal.round.view().get(),
            proposal.payload,
        );
        self.inner
            .lock()
            .unwrap()
            .finalizes
            .get(&key)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn mark_committed(&self, evidence: &Evidence) {
        let mut inner = self.inner.lock().unwrap();
        let key = evidence.key();
        inner.pending.remove(&key);
        inner.committed.insert(key);
    }
}

impl Reporter for EvidencePool {
    type Activity = Activity<Scheme, Digest>;

    fn report(&mut self, activity: Self::Activity) -> Feedback {
        if let Activity::Finalize(f) = &activity {
            self.record_finalize(f);
        } else if let Some(e) = Evidence::from_activity(&activity) {
            self.add(e);
        }
        Feedback::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use commonware_consensus::{
        Reporters,
        simplex::types::{Notarize, Proposal},
        types::{Epoch, Round, View},
    };
    use commonware_cryptography::{Hasher as _, Sha256, Signer as _, ed25519};
    use commonware_utils::ordered::Set;

    #[test]
    fn reporters_forward_conflicts_to_pool() {
        let keys: Vec<_> = (0..4u64).map(ed25519::PrivateKey::from_seed).collect();
        let participants = Set::from_iter_dedup(keys.iter().map(|k| k.public_key()));
        let scheme = Scheme::signer(b"ns", participants, keys[0].clone()).unwrap();
        let p = |d: &[u8]| {
            Proposal::new(
                Round::new(Epoch::new(3), View::new(5)),
                View::new(4),
                Sha256::hash(&[d]),
            )
        };
        let a = Notarize::sign(&scheme, p(b"a")).unwrap();
        let b = Notarize::sign(&scheme, p(b"b")).unwrap();
        let pool = EvidencePool::default();
        let mut reporters: Reporters<EvidencePool, EvidencePool> =
            Reporters::from((Some(EvidencePool::default()), Some(pool.clone())));
        reporters.report(Activity::ConflictingNotarize(ConflictingNotarize::new(
            a, b,
        )));
        let pending = pool.pending(0, 10);
        assert_eq!(pending.len(), 1);
        let mut rng = commonware_utils::test_rng();
        assert!(pending[0].verify(&mut rng, &scheme));
        use commonware_codec::{DecodeExt as _, Encode as _};
        let enc = pending[0].encode();
        assert!(
            enc.len() <= MAX_EVIDENCE_SIZE,
            "{} > {}",
            enc.len(),
            MAX_EVIDENCE_SIZE
        );
        assert_eq!(Evidence::decode(enc).unwrap(), pending[0]);
    }
}
