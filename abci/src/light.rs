//! Tendermint-shaped blocks, commits and validator sets for consensus engines that don't produce
//! Tendermint commits, so celestia-node bridges can follow the chain over celestia-core's
//! `BlockAPI` (see [`crate::grpc`] and docs/celestia-node-plan.md).
//!
//! The engine supplies, per height, a [`LightCommit`]: the validator set that finalized the block
//! and their signatures, plus an engine-specific proof. Signatures are over the engine's own
//! message (not Tendermint's canonical vote), so stock Tendermint light-client verification
//! rejects them; celestia-node verifies them with the engine-specific `proof` instead.
//!
//! Layout of what we serve:
//! - `Commit.BlockID.Hash` = the engine's block hash (`BlockRecord::hash`), `Header.LastBlockID`
//!   = the parent's. The header hash chain is the engine's hash chain.
//! - `Header.DataHash` = `Data.hash` = the app's data root (celestia-app), else the Tendermint
//!   tx Merkle root.
//! - `LastCommitHash`, `EvidenceHash`, `ValidatorsHash`, `NextValidatorsHash` are computed exactly as
//!   in Tendermint, so `Block.ValidateBasic` passes.

use crate::{
    driver::{BlockRecord, Validator},
    genesis::address,
    proto as pb,
};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use tendermint_proto::google::protobuf::Timestamp;

/// Tendermint's `BlockProtocol` (celestia-core v0.42).
pub const BLOCK_PROTOCOL: u64 = 11;
/// Size of a block part (`types.BlockPartSizeBytes`).
pub const BLOCK_PART_SIZE: usize = 65536;

/// The engine's finality data for one height.
#[derive(Clone, Debug, Default)]
pub struct LightCommit {
    /// Engine round/view, informational (Tendermint `Commit.Round`, clamped to i32).
    pub round: i32,
    /// The validator set that finalized this height (consensus keys, voting power).
    pub validators: Vec<Validator>,
    /// The validator set of the next height, if known (else `validators`).
    pub next_validators: Option<Vec<Validator>>,
    /// Signatures over the engine's finalization message: (consensus key, signature).
    pub signatures: Vec<([u8; 32], [u8; 64])>,
    /// Engine-specific proof that light clients verify the signatures with.
    pub proof: Bytes,
}

/// Engine callback: finality data for an ABCI height (`None` if not finalized or pruned).
pub type LightSource = Arc<dyn Fn(i64) -> BoxFuture<'static, Option<LightCommit>> + Send + Sync>;

// ---------------------------------------------------------------------------------------------
// Tendermint hashing
// ---------------------------------------------------------------------------------------------

/// `merkle.HashFromByteSlices` (RFC 6962 style; empty -> sha256 of nothing).
pub fn merkle_root<T: AsRef<[u8]>>(items: &[T]) -> [u8; 32] {
    match items.len() {
        0 => Sha256::digest([]).into(),
        1 => {
            let mut h = Sha256::new();
            h.update([0u8]);
            h.update(items[0].as_ref());
            h.finalize().into()
        }
        n => {
            let k = split_point(n);
            let l = merkle_root(&items[..k]);
            let r = merkle_root(&items[k..]);
            let mut h = Sha256::new();
            h.update([1u8]);
            h.update(l);
            h.update(r);
            h.finalize().into()
        }
    }
}

/// Largest power of two strictly less than `n` (n >= 2).
fn split_point(n: usize) -> usize {
    let mut k = 1;
    while k * 2 < n {
        k *= 2;
    }
    k
}

fn pub_key(key: &[u8; 32]) -> pb::crypto::PublicKey {
    pb::crypto::PublicKey {
        sum: Some(pb::crypto::public_key::Sum::Ed25519(key.to_vec())),
    }
}

/// Validators in Tendermint order: voting power descending, then address ascending.
pub fn sorted(vals: &[Validator]) -> Vec<Validator> {
    let mut v = vals.to_vec();
    v.sort_by(|a, b| b.power.cmp(&a.power).then(a.address.cmp(&b.address)));
    v
}

/// `ValidatorSet.Hash()`: Merkle root of `SimpleValidator{pub_key, voting_power}` in set order.
pub fn validators_hash(vals: &[Validator]) -> [u8; 32] {
    let leaves: Vec<Vec<u8>> = sorted(vals)
        .iter()
        .map(|v| {
            pb::types::SimpleValidator {
                pub_key: Some(pub_key(&v.public_key)),
                voting_power: v.power,
            }
            .encode_to_vec()
        })
        .collect();
    merkle_root(&leaves)
}

pub fn validator_set(vals: &[Validator], proposer: Option<[u8; 20]>) -> pb::types::ValidatorSet {
    let vals = sorted(vals);
    let to_pb = |v: &Validator| pb::types::Validator {
        address: v.address.to_vec(),
        pub_key: Some(pub_key(&v.public_key)),
        voting_power: v.power,
        proposer_priority: 0,
    };
    let proposer = proposer
        .and_then(|p| vals.iter().find(|v| v.address == p))
        .or(vals.first())
        .map(to_pb);
    pb::types::ValidatorSet {
        validators: vals.iter().map(to_pb).collect(),
        proposer,
        total_voting_power: vals.iter().map(|v| v.power).sum(),
    }
}

pub fn timestamp(ms: u64) -> Timestamp {
    Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

/// Go's zero `time.Time` (what an absent `CommitSig` must carry).
fn zero_time() -> Timestamp {
    Timestamp {
        seconds: -62135596800,
        nanos: 0,
    }
}

pub fn block_id(hash: &[u8]) -> pb::types::BlockId {
    pb::types::BlockId {
        hash: hash.to_vec(),
        part_set_header: Some(pb::types::PartSetHeader {
            total: 0,
            hash: Vec::new(),
        }),
    }
}

/// The Tendermint commit for a block: one `CommitSig` per validator in set order, `Commit` flag
/// with the engine signature for signers, `Absent` otherwise.
pub fn commit(height: i64, hash: &[u8], time_ms: u64, lc: &LightCommit) -> pb::types::Commit {
    let signatures = sorted(&lc.validators)
        .iter()
        .map(
            |v| match lc.signatures.iter().find(|(k, _)| *k == v.public_key) {
                Some((_, sig)) => pb::types::CommitSig {
                    block_id_flag: pb::types::BlockIdFlag::Commit as i32,
                    validator_address: v.address.to_vec(),
                    timestamp: Some(timestamp(time_ms)),
                    signature: sig.to_vec(),
                },
                None => pb::types::CommitSig {
                    block_id_flag: pb::types::BlockIdFlag::Absent as i32,
                    validator_address: Vec::new(),
                    timestamp: Some(zero_time()),
                    signature: Vec::new(),
                },
            },
        )
        .collect();
    pb::types::Commit {
        height,
        round: lc.round,
        block_id: Some(block_id(hash)),
        signatures,
    }
}

/// `Commit.Hash()`: Merkle root of the encoded `CommitSig`s.
pub fn commit_hash(c: &pb::types::Commit) -> [u8; 32] {
    let leaves: Vec<Vec<u8>> = c.signatures.iter().map(|s| s.encode_to_vec()).collect();
    merkle_root(&leaves)
}

/// `Data.Hash()` for blocks without a data root: Merkle root of the tx hashes (`Txs.Hash()`).
pub fn txs_hash(txs: &[Bytes]) -> [u8; 32] {
    let leaves: Vec<[u8; 32]> = txs.iter().map(|t| Sha256::digest(t).into()).collect();
    merkle_root(&leaves)
}

// ---------------------------------------------------------------------------------------------
// Blocks
// ---------------------------------------------------------------------------------------------

/// celestia-core's `tendermint.types.Data` (adds `square_size` and `hash`).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Data {
    #[prost(bytes = "bytes", repeated, tag = "1")]
    pub txs: Vec<Bytes>,
    #[prost(uint64, tag = "5")]
    pub square_size: u64,
    #[prost(bytes = "bytes", tag = "6")]
    pub hash: Bytes,
}

/// `tendermint.types.Block` with celestia-core's [`Data`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct Block {
    #[prost(message, optional, tag = "1")]
    pub header: Option<pb::types::Header>,
    #[prost(message, optional, tag = "2")]
    pub data: Option<Data>,
    #[prost(message, optional, tag = "3")]
    pub evidence: Option<pb::types::EvidenceList>,
    #[prost(message, optional, tag = "4")]
    pub last_commit: Option<pb::types::Commit>,
}

/// Everything about one height that the chain state provides.
pub struct HeaderInputs<'a> {
    pub chain_id: &'a str,
    pub app_version: u64,
    pub record: &'a BlockRecord,
    /// App hash before executing the block (after the parent).
    pub prev_app_hash: Bytes,
    pub light: &'a LightCommit,
    /// Commit of the parent (`None` at the initial height).
    pub last_commit: Option<pb::types::Commit>,
}

pub fn data(record: &BlockRecord) -> Data {
    let hash = if record.data_root.is_empty() {
        Bytes::copy_from_slice(&txs_hash(&record.txs))
    } else {
        record.data_root.clone()
    };
    Data {
        txs: record.txs.clone(),
        square_size: record.square_size,
        hash,
    }
}

pub fn block(i: HeaderInputs<'_>) -> Block {
    let r = i.record;
    let data = data(r);
    let last_commit = i.last_commit.unwrap_or(pb::types::Commit {
        height: 0,
        round: 0,
        block_id: Some(pb::types::BlockId::default()),
        signatures: Vec::new(),
    });
    let next = i
        .light
        .next_validators
        .as_deref()
        .unwrap_or(&i.light.validators);
    let header = pb::types::Header {
        version: Some(pb::version::Consensus {
            block: BLOCK_PROTOCOL,
            app: i.app_version,
        }),
        chain_id: i.chain_id.to_string(),
        height: r.height,
        time: Some(timestamp(r.time_ms)),
        // Height 1 has no previous block (as in Tendermint, which tendermint-rs enforces): the
        // parent there is the engine's genesis, which has no header.
        last_block_id: Some(if r.parent_hash.is_empty() || r.height == 1 {
            pb::types::BlockId::default()
        } else {
            block_id(&r.parent_hash)
        }),
        last_commit_hash: commit_hash(&last_commit).to_vec(),
        data_hash: data.hash.to_vec(),
        validators_hash: validators_hash(&i.light.validators).to_vec(),
        next_validators_hash: validators_hash(next).to_vec(),
        consensus_hash: Vec::new(),
        app_hash: i.prev_app_hash.to_vec(),
        last_results_hash: Vec::new(),
        evidence_hash: merkle_root::<&[u8]>(&[]).to_vec(),
        proposer_address: address(&r.proposer).to_vec(),
    };
    Block {
        header: Some(header),
        data: Some(data),
        evidence: Some(pb::types::EvidenceList {
            evidence: Vec::new(),
        }),
        last_commit: Some(last_commit),
    }
}

/// Split an encoded block into `BLOCK_PART_SIZE` parts (proofs omitted: celestia-node reassembles
/// parts without them).
pub fn parts(block: &Block) -> Vec<pb::types::Part> {
    let bytes = block.encode_to_vec();
    bytes
        .chunks(BLOCK_PART_SIZE)
        .enumerate()
        .map(|(i, c)| pb::types::Part {
            index: i as u32,
            bytes: c.to_vec(),
            proof: Some(pb::crypto::Proof::default()),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merkle_matches_tendermint() {
        // Vectors from CometBFT crypto/merkle/tree_test.go (TestHashFromByteSlices).
        assert_eq!(
            hex::encode(merkle_root::<&[u8]>(&[])),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex::encode(merkle_root(&[[1u8, 2, 3]])),
            "054edec1d0211f624fed0cbca9d4f9400b0e491c43742af2c5b0abebf0c990d8"
        );
        assert_eq!(
            hex::encode(merkle_root::<&[u8]>(&[&[]])),
            "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d"
        );
        assert_eq!(
            hex::encode(merkle_root(&[[1u8, 2, 3], [4, 5, 6]])),
            "82e6cfce00453804379b53962939eaa7906b39904be0813fcadd31b100773c4b"
        );
        assert_eq!(
            hex::encode(merkle_root(&[
                vec![1u8, 2],
                vec![3, 4],
                vec![5, 6],
                vec![7, 8],
                vec![9, 10]
            ])),
            "f326493eceab4f2d9ffbc78c59432a0a005d6ea98392045c74df5d14a113be18"
        );
    }
}
