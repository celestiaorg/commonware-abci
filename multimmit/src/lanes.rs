//! Which producer chain (lane) a transaction belongs to.
//!
//! Every validator produces its own chain of blocks, and marshal interleaves the chains. If two
//! transactions of one account landed on different chains, the later one (by sequence) could be
//! ordered first and fail. So a transaction's lane is derived from its first signer's public key
//! (from the Cosmos SDK `TxRaw.auth_info_bytes`), and every transaction of an account goes to the
//! same producer. Unparseable transactions fall back to the transaction hash.
//!
//! A producer includes a transaction if it owns its lane, or if the transaction has waited in
//! its mempool longer than [`FALLBACK_AFTER`] (the owner may be offline). Duplicates that result
//! from the fallback fail `CheckTx`/sequence checks harmlessly.

use prost::Message;
use sha2::{Digest as _, Sha256};
use std::time::Duration;

/// After this long, any producer includes a transaction regardless of its lane.
pub const FALLBACK_AFTER: Duration = Duration::from_secs(3);

#[derive(Clone, PartialEq, Message)]
struct TxRaw {
    #[prost(bytes = "vec", tag = "1")]
    body_bytes: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    auth_info_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct AuthInfo {
    #[prost(message, repeated, tag = "1")]
    signer_infos: Vec<SignerInfo>,
}

#[derive(Clone, PartialEq, Message)]
struct SignerInfo {
    #[prost(message, optional, tag = "1")]
    public_key: Option<Any>,
}

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

/// The key that determines a transaction's lane: its first signer's public key, or the
/// transaction itself.
fn lane_key(tx: &[u8]) -> Vec<u8> {
    TxRaw::decode(tx)
        .ok()
        .and_then(|raw| AuthInfo::decode(raw.auth_info_bytes.as_slice()).ok())
        .and_then(|auth| auth.signer_infos.into_iter().next())
        .and_then(|si| si.public_key)
        .filter(|pk| !pk.value.is_empty())
        .map(|pk| pk.value)
        .unwrap_or_else(|| tx.to_vec())
}

/// Index of the producer chain that owns `tx`, out of `chains`.
pub fn owner(tx: &[u8], chains: u32) -> u32 {
    let h = Sha256::digest(lane_key(tx));
    let x = u64::from_be_bytes(h[..8].try_into().unwrap());
    (x % u64::from(chains.max(1))) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tx(pubkey: &[u8], body: &[u8]) -> Vec<u8> {
        let auth = AuthInfo {
            signer_infos: vec![SignerInfo {
                public_key: Some(Any {
                    type_url: "/cosmos.crypto.secp256k1.PubKey".into(),
                    value: pubkey.to_vec(),
                }),
            }],
        };
        TxRaw {
            body_bytes: body.to_vec(),
            auth_info_bytes: auth.encode_to_vec(),
        }
        .encode_to_vec()
    }

    #[test]
    fn same_signer_same_lane() {
        for k in 0..50u8 {
            let a = tx(&[k; 33], b"send 1");
            let b = tx(&[k; 33], b"send 2, a different body");
            assert_eq!(owner(&a, 6), owner(&b, 6));
        }
        let lanes: std::collections::BTreeSet<_> =
            (0..60u8).map(|k| owner(&tx(&[k; 33], b"x"), 6)).collect();
        assert_eq!(lanes.len(), 6, "signers spread over all lanes");
        // Garbage falls back to the tx hash, still deterministic.
        assert_eq!(owner(b"garbage", 6), owner(b"garbage", 6));
    }
}
