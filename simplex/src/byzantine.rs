//! TEST ONLY: a vote sender that double-signs.
//!
//! Enabled with `ABCI_SIMPLEX_TEST_EQUIVOCATE=1`. For every notarize the engine sends, a second
//! notarize for a different payload in the same view is signed and sent to the same peers. Honest
//! nodes detect the conflict (`ConflictingNotarize`), include it in a block as evidence, and the
//! application slashes/tombstones the validator. Used by the end-to-end test; never enable it on
//! a real network.

use crate::block::Scheme;
use bytes::Bytes;
use commonware_actor::{Feedback, Unreliable};
use commonware_codec::{DecodeExt as _, Encode as _};
use commonware_consensus::simplex::types::{Notarize, Vote};
use commonware_cryptography::{Hasher as _, Sha256, ed25519, sha256::Digest};
use commonware_p2p::{CheckedSender, LimitedSender, Recipients, Sender as _};
use commonware_runtime::IoBufs;
use std::{sync::Arc, time::SystemTime};

#[derive(Clone)]
pub struct Equivocator<S> {
    inner: S,
    scheme: Arc<Scheme>,
}

impl<S> Equivocator<S> {
    pub fn new(inner: S, scheme: Arc<Scheme>) -> Self {
        Self { inner, scheme }
    }
}

pub struct EquivocatorChecked<'a, S: LimitedSender + 'a> {
    checked: S::Checked<'a>,
    spare: S,
    recipients: Recipients<S::PublicKey>,
    scheme: Arc<Scheme>,
}

impl<S> LimitedSender for Equivocator<S>
where
    S: LimitedSender<PublicKey = ed25519::PublicKey>,
{
    type PublicKey = ed25519::PublicKey;
    type Checked<'a>
        = EquivocatorChecked<'a, S>
    where
        Self: 'a;

    fn check(
        &mut self,
        recipients: Recipients<Self::PublicKey>,
    ) -> Result<Self::Checked<'_>, SystemTime> {
        let spare = self.inner.clone();
        let scheme = self.scheme.clone();
        let checked = self.inner.check(recipients.clone())?;
        Ok(EquivocatorChecked {
            checked,
            spare,
            recipients,
            scheme,
        })
    }
}

impl<'a, S> CheckedSender for EquivocatorChecked<'a, S>
where
    S: LimitedSender<PublicKey = ed25519::PublicKey> + 'a,
{
    type PublicKey = ed25519::PublicKey;

    fn recipients(&self) -> Vec<Self::PublicKey> {
        self.checked.recipients()
    }

    fn send(self, message: impl Into<IoBufs> + Send, priority: bool) -> Unreliable<Feedback> {
        let bufs: IoBufs = message.into();
        let raw = Bytes::copy_from_slice(bufs.coalesce().as_ref());
        let result = self.checked.send(raw.clone(), priority);
        if let Ok(Vote::Notarize(notarize)) = Vote::<Scheme, Digest>::decode(raw) {
            let mut proposal = notarize.proposal.clone();
            proposal.payload = Sha256::hash(&[proposal.payload.as_ref(), b"equivocate"]);
            if let Some(conflict) = Notarize::sign(self.scheme.as_ref(), proposal) {
                let mut spare = self.spare;
                let _ = spare.send(
                    self.recipients,
                    Vote::<Scheme, Digest>::Notarize(conflict).encode(),
                    priority,
                );
            }
        }
        result
    }
}
