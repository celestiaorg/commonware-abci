//! Light-client data for celestia-node (docs/celestia-node-plan.md): per finalized height, the
//! validator set, the finalization certificate's signatures and a [`Proof`] that lets a light
//! client check them without the Commonware codec.

use crate::{NAMESPACE, application::Shared, sync::MarshalCell};
use bytes::Bytes;
use commonware_abci::light::{LightCommit, LightSource};
use commonware_consensus::types::Height;
use commonware_cryptography::{Digestible as _, Verifier as _, ed25519, sha256::Digest};
use commonware_utils::union;
use std::sync::Arc;
use tracing::warn;

/// Version of the [`Proof`] encoding.
pub const PROOF_VERSION: u8 = 1;

/// What a light client needs besides the Tendermint-shaped header/commit/validator set:
///
/// ```text
/// version u8 (= 1) | height_offset i64 | epoch u64 | view u64 | parent_view u64
/// | header_len u32 | header_bytes (`Block::header_bytes`)
/// ```
///
/// (big-endian). The certificate signs `Finalize(Proposal{Round{epoch, view}, parent_view,
/// sha256(header_bytes)})`; ABCI height = `height_offset + header.height`.
pub struct Proof {
    pub height_offset: i64,
    pub epoch: u64,
    pub view: u64,
    pub parent_view: u64,
    pub header: Vec<u8>,
}

impl Proof {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(37 + self.header.len());
        b.push(PROOF_VERSION);
        b.extend_from_slice(&self.height_offset.to_be_bytes());
        b.extend_from_slice(&self.epoch.to_be_bytes());
        b.extend_from_slice(&self.view.to_be_bytes());
        b.extend_from_slice(&self.parent_view.to_be_bytes());
        b.extend_from_slice(&(self.header.len() as u32).to_be_bytes());
        b.extend_from_slice(&self.header);
        b
    }
}

fn uvarint(b: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        b.push((v as u8) | 0x80);
        v >>= 7;
    }
    b.push(v as u8);
}

/// Namespace of finalize votes: `"_COMMONWARE_ABCI_SIMPLEX_" ‖ chain_id ‖ "_FINALIZE"`.
pub fn finalize_namespace(chain_id: &str) -> Vec<u8> {
    union(&union(NAMESPACE, chain_id.as_bytes()), b"_FINALIZE")
}

/// The finalize vote message: `Proposal{Round{epoch, view}, parent_view, payload}` with LEB128
/// varints (written by hand, as the Go verifier does; checked against real certificates in
/// [`source`]). Signed as ed25519 over `uvarint(len(ns)) ‖ ns ‖ message`.
pub fn finalize_message(epoch: u64, view: u64, parent_view: u64, payload: &Digest) -> Vec<u8> {
    let mut b = Vec::with_capacity(64);
    uvarint(&mut b, epoch);
    uvarint(&mut b, view);
    uvarint(&mut b, parent_view);
    b.extend_from_slice(payload.as_ref());
    b
}

/// The engine's [`LightSource`]: built from the marshal's finalized blocks and certificates.
pub fn source(shared: Shared, marshal: MarshalCell) -> LightSource {
    Arc::new(move |h: i64| {
        let shared = shared.clone();
        let marshal = marshal.clone();
        Box::pin(async move {
            let offset = shared.driver.genesis().initial_height - 1;
            let ch = u64::try_from(h - offset).ok().filter(|c| *c > 0)?;
            let m = marshal.get()?;
            let height = Height::new(ch);
            let block = m.get_block(height).await?;
            let block = block.inner();
            let fin = m.get_finalization(height).await?;
            if fin.proposal.payload != block.digest() {
                warn!(height = h, "finalization does not match the stored block");
                return None;
            }
            let epoch = fin.proposal.round.epoch();
            let view = fin.proposal.round.view().get();
            let parent_view = fin.proposal.parent.get();
            let config = shared.epochs.config(epoch)?;
            let members = config.members().ok()?;
            let chain_id = shared.chain_id();
            let ns = finalize_namespace(&chain_id);
            let msg = finalize_message(epoch.get(), view, parent_view, &fin.proposal.payload);
            let mut signatures = Vec::new();
            for (signer, sig) in fin
                .certificate
                .signers
                .iter()
                .zip(fin.certificate.signatures.iter())
            {
                let key = *members.consensus.get(signer.get() as usize)?;
                let sig: ed25519::Signature = sig.get()?.clone();
                let ok = crate::config::to_public(&key).is_ok_and(|pk| pk.verify(&ns, &msg, &sig));
                if !ok {
                    // Never serve a proof light clients would reject: it means our message
                    // encoding diverged from Commonware's.
                    warn!(
                        height = h,
                        "certificate signature does not verify over the light message"
                    );
                    return None;
                }
                let raw: [u8; 64] = sig.as_ref().try_into().ok()?;
                signatures.push((key, raw));
            }
            let next_validators = (height == shared.epochs.last(epoch))
                .then(|| shared.epochs.config(epoch.next()))
                .flatten()
                .map(|c| c.app_validators());
            let proof = Proof {
                height_offset: offset,
                epoch: epoch.get(),
                view,
                parent_view,
                header: block.header_bytes(),
            };
            Some(LightCommit {
                round: view.min(i32::MAX as u64) as i32,
                validators: config.app_validators(),
                next_validators,
                signatures,
                proof: Bytes::from(proof.encode()),
            })
        })
    })
}
