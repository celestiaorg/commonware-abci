//! Light-client proofs for celestia-node (docs/multimmit-celestia-plan.md).
//!
//! The node records every L-QC the engine verifies (expanded into explicit votes), every finalized
//! producer block's header, and which producer block first attested each ABCI height. A proof for
//! an ABCI height shows that a producer block attesting it is final: it is an ancestor of block
//! `k` of a leader proposal (the anchor, or a payload no L-QC voter positioned below), and the
//! leader has `n - f` votes.
//!
//! Proof encoding (big-endian, `len` = u32):
//!
//! ```text
//! kind u8 (2) | version u8 (1) | epoch u64 | view u64 | chain u32 | k u32 | len, vote namespace
//! | len, leader block | n u32 | n x (consensus key [32], len, vote body, signature [64])
//! | m u32 | m x (len, producer header)        -- F (block k of the proposal) down to A
//! | len, A's light body | entry u32            -- index of the attestation of the height
//! | transition: 0u8 | 1u8 len, certificate (reserved)
//! ```

use crate::{body::Block, committee::Suite, shared::Shared};
use bytes::Bytes;
use commonware_abci::light::{LightCommit, LightSource};
use commonware_actor::Feedback;
use commonware_codec::Encode as _;
use commonware_consensus::{
    Reporter,
    multimmit::types::{Activity, CodecConfig, DigestedLeader, Lqc},
};
use commonware_cryptography::{Sha256, Verifier as _, ed25519, sha256::Digest};
use std::sync::Arc;
use tracing::{debug, warn};

pub const PROOF_KIND: u8 = 2;
pub const PROOF_VERSION: u8 = 1;
/// Producer blocks walked from an attesting block to one an L-QC covers.
const MAX_WALK: usize = 1024;

fn key(prefix: &str, d: &[u8]) -> String {
    format!("mm/{prefix}/{}", hex::encode(d))
}

fn put_len(b: &mut Vec<u8>, v: &[u8]) {
    b.extend_from_slice(&(v.len() as u32).to_be_bytes());
    b.extend_from_slice(v);
}

/// Record a finalized producer block (called by the executor in delivery order).
pub fn record_block(shared: &Shared, block: &Block) -> anyhow::Result<()> {
    let d = &shared.driver;
    let header = block.header();
    let digest = header.digest::<Sha256>();
    let hk = key("hdr", digest.as_ref());
    if d.get_meta(&hk).is_some() {
        return Ok(());
    }
    d.put_meta(&hk, &header.encode())?;
    d.put_meta(&key("child", header.parent().as_ref()), digest.as_ref())?;
    let body = block.body();
    if !body.attestations.is_empty() {
        d.put_meta(&key("lb", digest.as_ref()), &body.light_bytes())?;
        for a in &body.attestations {
            let ak = format!("mm/att/{}", a.height);
            if d.get_meta(&ak).is_none() {
                d.put_meta(&ak, digest.as_ref())?;
            }
        }
    }
    Ok(())
}

/// Records verified L-QCs of one epoch.
#[derive(Clone)]
pub struct LightReporter {
    shared: Shared,
    codec: CodecConfig,
    /// Consensus key of each participant (by participant index).
    consensus: Arc<Vec<[u8; 32]>>,
    vote_namespace: Arc<Vec<u8>>,
}

impl LightReporter {
    pub fn new(
        shared: Shared,
        codec: CodecConfig,
        consensus: Vec<[u8; 32]>,
        namespace: &[u8],
    ) -> Self {
        Self {
            shared,
            codec,
            consensus: Arc::new(consensus),
            vote_namespace: Arc::new(commonware_utils::union(namespace, b"_VOTE")),
        }
    }

    fn record(&self, lqc: &Lqc<Suite, Digest>) -> anyhow::Result<()> {
        let d = &self.shared.driver;
        let leader = lqc.leader();
        let round = leader.round();
        let (epoch, view) = (round.epoch().get(), round.view().get());
        let lk = format!("mm/lqc/{epoch}/{view}");
        if d.get_meta(&lk).is_some() {
            return Ok(());
        }
        let chains = leader.proposals().len();
        let mut mins = vec![u32::MAX; chains];
        let mut votes = Vec::new();
        for (i, signer) in lqc.tally().signers().iter().enumerate() {
            let body = lqc
                .tally()
                .vote(DigestedLeader::new::<Sha256>(leader), signer, self.codec)
                .map_err(|e| anyhow::anyhow!("expanding vote: {e:?}"))?;
            let bytes = body.encode();
            let sig: &ed25519::Signature = lqc
                .signature()
                .get(i)
                .and_then(|s| s.get())
                .ok_or_else(|| anyhow::anyhow!("missing signature {i}"))?;
            let consensus = *self
                .consensus
                .get(signer.get() as usize)
                .ok_or_else(|| anyhow::anyhow!("unknown signer"))?;
            // Never record a vote light clients would reject: our message layout must match
            // Commonware's exactly.
            let pk = crate::config::to_public(&consensus)?;
            anyhow::ensure!(
                pk.verify(&self.vote_namespace, &bytes, sig),
                "vote signature does not verify over the light message"
            );
            for (c, p) in body.positions().iter().enumerate() {
                mins[c] = mins[c].min(p.get());
            }
            votes.push((consensus, bytes, sig.as_ref().to_vec()));
        }
        let mut rec = Vec::new();
        put_len(&mut rec, &self.vote_namespace);
        put_len(&mut rec, &leader.encode());
        rec.extend_from_slice(&(votes.len() as u32).to_be_bytes());
        for (k, body, sig) in &votes {
            rec.extend_from_slice(k);
            put_len(&mut rec, body);
            rec.extend_from_slice(sig);
        }
        d.put_meta(&lk, &rec)?;
        for (c, proposal) in leader.proposals().iter().enumerate() {
            let cover = |digest: &Digest, k: u32| -> anyhow::Result<()> {
                let ck = key("cov", digest.as_ref());
                if d.get_meta(&ck).is_none() {
                    let mut v = Vec::with_capacity(24);
                    v.extend_from_slice(&epoch.to_be_bytes());
                    v.extend_from_slice(&view.to_be_bytes());
                    v.extend_from_slice(&(c as u32).to_be_bytes());
                    v.extend_from_slice(&k.to_be_bytes());
                    d.put_meta(&ck, &v)?;
                }
                Ok(())
            };
            cover(&proposal.anchor().block_ref::<Sha256>().digest(), 0)?;
            let upto = (mins[c] as usize).min(proposal.payloads().len());
            for (j, p) in proposal.payloads()[..upto].iter().enumerate() {
                cover(p, j as u32 + 1)?;
            }
        }
        debug!(epoch, view, votes = votes.len(), "recorded L-QC");
        Ok(())
    }
}

impl Reporter for LightReporter {
    type Activity = Activity<Suite, Digest>;

    fn report(&mut self, activity: Self::Activity) -> Feedback {
        if let Activity::Proven { proof, .. } = activity
            && let Err(err) = self.record(proof.lqc())
        {
            warn!(?err, "cannot record L-QC");
        }
        Feedback::Ok
    }
}

fn be_u64(b: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(b[at..at + 8].try_into().unwrap())
}

fn be_u32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(b[at..at + 4].try_into().unwrap())
}

/// Index of the attestation of `height` in a light body (see `Body::light_bytes`).
fn entry_index(light: &[u8], height: i64) -> Option<u32> {
    // namespace (31) | version | timestamp | txs digest | registry digest | n
    let mut at = 31 + 1 + 8 + 32 + 32;
    let n = be_u32(light, at);
    at += 4;
    for i in 0..n {
        let h = i64::from_be_bytes(light.get(at..at + 8)?.try_into().ok()?);
        if h == height {
            return Some(i);
        }
        at += 8 + 32 + 32 + 8 + 8;
        let dl = be_u32(light, at) as usize;
        at += 4 + dl;
        let al = be_u32(light, at) as usize;
        at += 4 + al;
    }
    None
}

/// A built proof: the L-QC's epoch, its (consensus key, signature) pairs, and the proof bytes.
type Built = (u64, Vec<([u8; 32], [u8; 64])>, Vec<u8>);

/// Build the proof for ABCI height `height`, if the node has the data yet.
pub fn proof(shared: &Shared, height: i64) -> Option<Built> {
    let d = &shared.driver;
    let a = d.get_meta(&format!("mm/att/{height}"))?;
    // Walk A -> children until a block some L-QC covers.
    let mut walk = vec![a.clone()];
    let mut cur = a;
    let cov = loop {
        if let Some(c) = d.get_meta(&key("cov", &cur)) {
            break c;
        }
        if walk.len() > MAX_WALK {
            return None;
        }
        cur = d.get_meta(&key("child", &cur))?;
        walk.push(cur.clone());
    };
    let (epoch, view) = (be_u64(&cov, 0), be_u64(&cov, 8));
    let (chain, k) = (be_u32(&cov, 16), be_u32(&cov, 20));
    let lqc = d.get_meta(&format!("mm/lqc/{epoch}/{view}"))?;
    let light = d.get_meta(&key("lb", &walk[0]))?;
    let entry = entry_index(&light, height)?;

    // Parse the stored L-QC record for the commit's signatures.
    let mut at = 0;
    let nsl = be_u32(&lqc, at) as usize;
    at += 4 + nsl;
    let ll = be_u32(&lqc, at) as usize;
    at += 4 + ll;
    let n = be_u32(&lqc, at);
    at += 4;
    let mut sigs = Vec::new();
    for _ in 0..n {
        let k: [u8; 32] = lqc[at..at + 32].try_into().ok()?;
        at += 32;
        let bl = be_u32(&lqc, at) as usize;
        at += 4 + bl;
        let s: [u8; 64] = lqc[at..at + 64].try_into().ok()?;
        at += 64;
        sigs.push((k, s));
    }

    let mut p = Vec::with_capacity(lqc.len() + 4096);
    p.push(PROOF_KIND);
    p.push(PROOF_VERSION);
    p.extend_from_slice(&epoch.to_be_bytes());
    p.extend_from_slice(&view.to_be_bytes());
    p.extend_from_slice(&chain.to_be_bytes());
    p.extend_from_slice(&k.to_be_bytes());
    p.extend_from_slice(&lqc);
    p.extend_from_slice(&(walk.len() as u32).to_be_bytes());
    for digest in walk.iter().rev() {
        put_len(&mut p, &d.get_meta(&key("hdr", digest))?);
    }
    put_len(&mut p, &light);
    p.extend_from_slice(&entry.to_be_bytes());
    p.push(0);
    Some((epoch, sigs, p))
}

/// The engine's [`LightSource`] for the gRPC BlockAPI.
pub fn source(shared: Shared) -> LightSource {
    Arc::new(move |h: i64| {
        let shared = shared.clone();
        Box::pin(async move {
            let (epoch, signatures, proof) = proof(&shared, h)?;
            let validators = shared.config(epoch)?.app_validators();
            Some(LightCommit {
                round: 0,
                validators,
                next_validators: None,
                signatures,
                proof: Bytes::from(proof),
            })
        })
    })
}
