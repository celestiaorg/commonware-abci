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

/// Version of the [`Proof`] encoding for a block with its own finalization certificate.
pub const PROOF_VERSION: u8 = 1;
/// Version for a block finalized through a descendant's certificate.
pub const PROOF_VERSION_CHAIN: u8 = 3; // 2 is the Multimmit proof kind
/// How far ahead (within the epoch) to look for a descendant's certificate.
const MAX_CHAIN: u64 = 256;

/// What a light client needs besides the Tendermint-shaped header/commit/validator set:
///
/// ```text
/// v1: version u8 (= 1) | height_offset i64 | epoch u64 | view u64 | parent_view u64
///     | header_len u32 | header_bytes (`Block::header_bytes`)
/// v3: version u8 (= 3) | height_offset i64 | epoch u64 | view u64 | parent_view u64
///     | n u32 | n x (len u32, header_bytes)     certified block first, target block last
/// ```
///
/// (big-endian). The certificate signs `Finalize(Proposal{Round{epoch, view}, parent_view,
/// sha256(first header)})`; ABCI height = `height_offset + target.height`. In v3 each header's
/// parent digest is the sha256 of the next one, so the certificate finalizes the whole chain down
/// to the target: simplex finalizes a block whose own finalize votes never reached a quorum
/// through a descendant's certificate, and no certificate for it exists anywhere.
pub struct Proof {
    pub height_offset: i64,
    pub epoch: u64,
    pub view: u64,
    pub parent_view: u64,
    /// Certified block first, target block last (one header: the target is certified).
    pub headers: Vec<Vec<u8>>,
}

impl Proof {
    pub fn encode(&self) -> Vec<u8> {
        let len: usize = self.headers.iter().map(|h| h.len() + 4).sum();
        let mut b = Vec::with_capacity(37 + len);
        b.push(if self.headers.len() == 1 {
            PROOF_VERSION
        } else {
            PROOF_VERSION_CHAIN
        });
        b.extend_from_slice(&self.height_offset.to_be_bytes());
        b.extend_from_slice(&self.epoch.to_be_bytes());
        b.extend_from_slice(&self.view.to_be_bytes());
        b.extend_from_slice(&self.parent_view.to_be_bytes());
        if self.headers.len() != 1 {
            b.extend_from_slice(&(self.headers.len() as u32).to_be_bytes());
        }
        for h in &self.headers {
            b.extend_from_slice(&(h.len() as u32).to_be_bytes());
            b.extend_from_slice(h);
        }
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
            let block = block.inner().clone();
            // The block's own certificate, or the nearest descendant's within the epoch (a
            // block finalized implicitly has none) with the chain of headers down to it.
            let last = shared.epochs.last(shared.epochs.epoch_of(height));
            let mut headers = vec![block.header_bytes()];
            let mut child = block.clone();
            let mut found = m
                .get_finalization(height)
                .await
                .map(|f| (f, block.digest()));
            let mut next = ch;
            while found.is_none() {
                next += 1;
                if next > last.get() || next > ch + MAX_CHAIN {
                    return None;
                }
                let b = m.get_block(Height::new(next)).await?;
                let b = b.inner().clone();
                if b.parent != child.digest() {
                    warn!(height = h, "finalized chain does not link");
                    return None;
                }
                headers.push(b.header_bytes());
                found = m
                    .get_finalization(Height::new(next))
                    .await
                    .map(|f| (f, b.digest()));
                child = b;
            }
            let (fin, certified) = found?;
            if fin.proposal.payload != certified {
                warn!(height = h, "finalization does not match the stored block");
                return None;
            }
            headers.reverse();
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
                headers,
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
