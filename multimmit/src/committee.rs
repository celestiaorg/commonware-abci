//! The Multimmit committee of an epoch, derived deterministically from the validator set.
//!
//! Participants are the validators' node (p2p) keys, sorted. Every participant produces one
//! chain: participant `i` owns chain `i`.

use commonware_consensus::{
    multimmit::{
        config::{Parameters, Protocol, Tuning},
        scheme::{Generic, ed25519 as suite},
        types::{BlockRef, CertificateId, ChainId, CodecConfig, EpochGenesis, PathLimits},
    },
    types::{Epoch, Height, Participant, ViewDelta},
};
use commonware_cryptography::{Hasher as _, Sha256, ed25519, sha256::Digest};
use commonware_utils::ordered::Set;
use std::{sync::Arc, time::Duration};

/// The signing suite: Ed25519 for every role (votes, DA and nullification certificates list
/// their signatures, so no key ceremony is needed).
pub type Suite = suite::Scheme;
pub type Scheme = Generic<Suite>;

/// Blocks a producer may run ahead of its last DA-certified block.
pub const PIPELINE_DEPTH: u32 = 32;
/// Uncertified blocks a vote may extend a chain by.
pub const EXTENSION_BOUND: u32 = 16;

const NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_";

pub struct Committee {
    pub protocol: Protocol<Digest>,
    pub participants: Set<ed25519::PublicKey>,
    /// Our position, if we are a participant.
    pub me: Option<Participant>,
    /// Signing scheme (verifier only for non-participants).
    pub scheme: Scheme,
    /// Keyless verifier.
    pub verifier: Scheme,
}

impl Committee {
    /// `seed` binds the committee to the chain (chain id, genesis hash, epoch inputs).
    pub fn new(
        chain_id: &str,
        seed: &[u8],
        epoch: Epoch,
        participants: Set<ed25519::PublicKey>,
        key: &ed25519::PrivateKey,
    ) -> anyhow::Result<Self> {
        use commonware_cryptography::Signer as _;
        let n = participants.len();
        let namespace = Sha256::hash(&[
            NAMESPACE,
            chain_id.as_bytes(),
            seed,
            &epoch.get().to_be_bytes(),
        ]);
        let producers: Vec<Participant> = (0..n).map(Participant::from_usize).collect();
        let parameters = Arc::new(
            Parameters::new(
                epoch,
                namespace.as_ref(),
                n,
                producers,
                PathLimits::new(PIPELINE_DEPTH, EXTENSION_BOUND),
            )
            .map_err(|e| anyhow::anyhow!("invalid multimmit parameters: {e:?}"))?,
        );
        let protocol = Protocol::from_parameters(parameters.clone(), genesis(&namespace, epoch, n))
            .map_err(|e| anyhow::anyhow!("invalid multimmit genesis: {e:?}"))?;
        let me = participants
            .position(&key.public_key())
            .map(Participant::from_usize);
        let verifier = Suite::verifier(&parameters, participants.clone())
            .map_err(|e| anyhow::anyhow!("verifier: {e:?}"))?;
        let scheme = match me {
            Some(_) => Suite::signer(&parameters, participants.clone(), key.clone())
                .map_err(|e| anyhow::anyhow!("signer: {e:?}"))?,
            None => verifier.clone(),
        };
        Ok(Self {
            protocol,
            participants,
            me,
            scheme,
            verifier,
        })
    }

    pub fn codec(&self) -> CodecConfig {
        self.protocol.codec_config()
    }

    pub fn chains(&self) -> u32 {
        self.participants.len() as u32
    }

    pub fn my_chain(&self) -> Option<ChainId> {
        self.me.and_then(|p| self.protocol.producer_chain(p))
    }
}

/// Synthetic genesis facts: one tip per chain at height 0, all derived from the namespace.
fn genesis(namespace: &Digest, epoch: Epoch, chains: usize) -> EpochGenesis<Digest> {
    let d = |label: &[u8], i: u64| Sha256::hash(&[namespace.as_ref(), label, &i.to_be_bytes()]);
    let tips = (0..chains as u32)
        .map(|c| BlockRef::new(ChainId::new(c), Height::zero(), d(b"tip", c.into())))
        .collect();
    EpochGenesis::new(
        epoch,
        d(b"leader", 0),
        CertificateId::new(d(b"vqc", 0)),
        CertificateId::new(d(b"lqc", 0)),
        tips,
    )
    .expect("genesis names one tip per chain")
}

/// Engine tuning shared by every node.
pub fn tuning(view_timeout: Duration, min_view: Duration) -> Tuning {
    Tuning {
        production_interval: Duration::from_millis(100),
        view_retention: ViewDelta::new(64),
        min_view_duration: Some(min_view),
        ..Tuning::new(view_timeout)
    }
}
