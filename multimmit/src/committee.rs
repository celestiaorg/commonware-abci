//! The Multimmit committee of an epoch, derived deterministically from its [`EpochConfig`].
//!
//! Participants are the validators' node (p2p) keys, sorted; each signs with its consensus key
//! (the SDK validator key). Every participant produces one chain: participant `i` owns chain `i`.
//! Nodes outside the committee run the engine as observers (verifier-only scheme).

use crate::config::{EpochConfig, Members, to_public};
use commonware_codec::Encode as _;
use commonware_consensus::{
    multimmit::{
        config::{Parameters, Protocol, Tuning},
        scheme::{
            Generic,
            ed25519::{self as suite, da, nullify, ordinary},
        },
        types::{BlockRef, CertificateId, ChainId, CodecConfig, EpochGenesis, PathLimits},
    },
    types::{Epoch, Height, Participant, ViewDelta},
};
use commonware_cryptography::{Hasher as _, Sha256, ed25519, sha256::Digest};
use std::{sync::Arc, time::Duration};

pub type Suite = suite::Scheme;
pub type Scheme = Generic<Suite>;

/// Blocks a producer may run ahead of its last DA-certified block.
pub const PIPELINE_DEPTH: u32 = 32;
/// Uncertified blocks a vote may extend a chain by.
pub const EXTENSION_BOUND: u32 = 16;

const NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_";

pub struct Committee {
    pub protocol: Protocol<Digest>,
    pub members: Members,
    /// Our position, if we are a participant.
    pub me: Option<Participant>,
    /// Signing scheme (verifier-only for observers).
    pub scheme: Scheme,
    /// Keyless verifier.
    pub verifier: Scheme,
}

fn build(
    parameters: &Arc<Parameters>,
    members: &Members,
    key: Option<ed25519::PrivateKey>,
) -> anyhow::Result<Scheme> {
    let ns = parameters.namespace();
    let signing: Vec<ed25519::PublicKey> = members
        .consensus
        .iter()
        .map(to_public)
        .collect::<anyhow::Result<_>>()?;
    let p = members.participants.clone();
    Generic::new(
        parameters,
        ordinary::Scheme::with_signing_keys(ns, p.clone(), signing.clone(), key.clone()),
        da::Scheme::with_signing_keys(ns, p.clone(), signing.clone(), key.clone()),
        nullify::Scheme::with_signing_keys(ns, p, signing, key),
    )
    .map_err(|e| anyhow::anyhow!("scheme: {e:?}"))
}

impl Committee {
    pub fn new(
        chain_id: &str,
        genesis_hash: &[u8],
        epoch: u64,
        config: &EpochConfig,
        node_key: &ed25519::PublicKey,
        consensus_key: &ed25519::PrivateKey,
    ) -> anyhow::Result<Self> {
        use commonware_cryptography::Signer as _;
        let members = config.members()?;
        let n = members.participants.len();
        // The namespace binds every signature to the chain, the epoch and its exact committee.
        let namespace = Sha256::hash(&[
            NAMESPACE,
            chain_id.as_bytes(),
            genesis_hash,
            &epoch.to_be_bytes(),
            &config.encode(),
        ]);
        let producers: Vec<Participant> = (0..n).map(Participant::from_usize).collect();
        let parameters = Arc::new(
            Parameters::new(
                Epoch::new(epoch),
                namespace.as_ref(),
                n,
                producers,
                PathLimits::new(PIPELINE_DEPTH, EXTENSION_BOUND),
            )
            .map_err(|e| anyhow::anyhow!("invalid multimmit parameters: {e:?}"))?,
        );
        let protocol = Protocol::from_parameters(
            parameters.clone(),
            genesis(&namespace, Epoch::new(epoch), n),
        )
        .map_err(|e| anyhow::anyhow!("invalid multimmit genesis: {e:?}"))?;
        let me = members
            .participants
            .position(node_key)
            .map(Participant::from_usize)
            // Only sign if our consensus key is the one registered for this identity.
            .filter(|p| {
                members.consensus[p.get() as usize]
                    == crate::config::key_bytes(&consensus_key.public_key())
            });
        let verifier = build(&parameters, &members, None)?;
        let scheme = match me {
            Some(_) => build(&parameters, &members, Some(consensus_key.clone()))?,
            None => verifier.clone(),
        };
        Ok(Self {
            protocol,
            members,
            me,
            scheme,
            verifier,
        })
    }

    pub fn codec(&self) -> CodecConfig {
        self.protocol.codec_config()
    }

    pub fn chains(&self) -> u32 {
        self.members.participants.len() as u32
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
