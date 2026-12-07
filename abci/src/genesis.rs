//! CometBFT `genesis.json` and `priv_validator_key.json` parsing.
//!
//! In a normal deployment CometBFT reads these files and feeds them to the application through
//! `InitChain`. Without CometBFT, the consensus driver has to do it.

use crate::proto::{abci as pb, crypto, types};
use anyhow::{Context as _, anyhow, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use sha2::{Digest as _, Sha256};
use std::path::Path;
use tendermint_proto::google;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

/// Parsed genesis document.
#[derive(Clone, Debug)]
pub struct Genesis {
    pub chain_id: String,
    pub genesis_time: OffsetDateTime,
    pub initial_height: i64,
    pub app_state: Vec<u8>,
    pub consensus_params: Option<types::ConsensusParams>,
    pub validators: Vec<pb::ValidatorUpdate>,
    /// SHA-256 of the raw genesis file (useful to derive a chain-specific consensus genesis).
    pub file_hash: [u8; 32],
    /// The raw genesis file (served by the `genesis` RPC).
    pub raw: std::sync::Arc<Vec<u8>>,
}

#[derive(Deserialize)]
struct RawGenesis {
    chain_id: String,
    genesis_time: String,
    #[serde(default)]
    initial_height: Option<Value>,
    #[serde(default)]
    app_state: Option<Box<RawValue>>,
    /// SDK >= v0.50 (`AppGenesis`) layout.
    #[serde(default)]
    consensus: Option<RawConsensus>,
    /// CometBFT / legacy layout.
    #[serde(default)]
    consensus_params: Option<Value>,
    #[serde(default)]
    validators: Option<Vec<RawValidator>>,
}

#[derive(Deserialize)]
struct RawConsensus {
    #[serde(default)]
    validators: Option<Vec<RawValidator>>,
    #[serde(default)]
    params: Option<Value>,
}

#[derive(Deserialize)]
struct RawValidator {
    pub_key: RawPubKey,
    power: Value,
}

#[derive(Deserialize)]
struct RawPubKey {
    #[serde(rename = "type")]
    kind: String,
    value: String,
}

fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn field_i64(v: &Value, key: &str) -> Option<i64> {
    v.get(key).and_then(as_i64)
}

pub fn timestamp(t: OffsetDateTime) -> google::protobuf::Timestamp {
    google::protobuf::Timestamp {
        seconds: t.unix_timestamp(),
        nanos: t.nanosecond() as i32,
    }
}

fn parse_params(v: &Value) -> types::ConsensusParams {
    let block = v.get("block").map(|b| types::BlockParams {
        max_bytes: field_i64(b, "max_bytes").unwrap_or(22_020_096),
        max_gas: field_i64(b, "max_gas").unwrap_or(-1),
    });
    let evidence = v.get("evidence").map(|e| {
        let nanos = field_i64(e, "max_age_duration").unwrap_or(172_800_000_000_000);
        types::EvidenceParams {
            max_age_num_blocks: field_i64(e, "max_age_num_blocks").unwrap_or(100_000),
            max_age_duration: Some(google::protobuf::Duration {
                seconds: nanos / 1_000_000_000,
                nanos: (nanos % 1_000_000_000) as i32,
            }),
            max_bytes: field_i64(e, "max_bytes").unwrap_or(1_048_576),
        }
    });
    let validator = v.get("validator").map(|val| types::ValidatorParams {
        pub_key_types: val
            .get("pub_key_types")
            .and_then(|t| t.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_else(|| vec!["ed25519".into()]),
    });
    let version = v.get("version").map(|ver| types::VersionParams {
        app: field_i64(ver, "app").unwrap_or(0) as u64,
    });
    let abci = v.get("abci").map(|a| types::AbciParams {
        vote_extensions_enable_height: field_i64(a, "vote_extensions_enable_height").unwrap_or(0),
    });
    types::ConsensusParams {
        block,
        evidence,
        validator,
        version,
        abci,
    }
}

fn parse_validator(v: &RawValidator) -> anyhow::Result<pb::ValidatorUpdate> {
    if !v.pub_key.kind.contains("Ed25519") && v.pub_key.kind != "ed25519" {
        bail!("unsupported validator key type {}", v.pub_key.kind);
    }
    let key = B64.decode(&v.pub_key.value)?;
    Ok(pb::ValidatorUpdate {
        pub_key: Some(crypto::PublicKey {
            sum: Some(crypto::public_key::Sum::Ed25519(key)),
        }),
        power: as_i64(&v.power).ok_or_else(|| anyhow!("invalid power"))?,
    })
}

impl Genesis {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&bytes)
    }

    pub fn parse(bytes: &[u8]) -> anyhow::Result<Self> {
        let raw: RawGenesis = serde_json::from_slice(bytes).context("parsing genesis")?;
        let genesis_time =
            OffsetDateTime::parse(&raw.genesis_time, &Rfc3339).context("parsing genesis_time")?;
        let initial_height = raw
            .initial_height
            .as_ref()
            .and_then(as_i64)
            .unwrap_or(1)
            .max(1);
        let params = raw
            .consensus
            .as_ref()
            .and_then(|c| c.params.clone())
            .or(raw.consensus_params.clone());
        let validators = raw
            .consensus
            .as_ref()
            .and_then(|c| c.validators.as_ref())
            .or(raw.validators.as_ref())
            .map(|vs| {
                vs.iter()
                    .map(parse_validator)
                    .collect::<anyhow::Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            chain_id: raw.chain_id,
            genesis_time,
            initial_height,
            app_state: raw
                .app_state
                .map(|r| r.get().as_bytes().to_vec())
                .unwrap_or_else(|| b"{}".to_vec()),
            consensus_params: params.as_ref().map(parse_params),
            validators,
            file_hash: Sha256::digest(bytes).into(),
            raw: std::sync::Arc::new(bytes.to_vec()),
        })
    }

    /// A top-level section of the genesis file that the application ignores (e.g. `"simplex"`),
    /// used to carry consensus-engine parameters that must be identical on every node.
    pub fn section(&self, key: &str) -> Option<Value> {
        let v: Value = serde_json::from_slice(&self.raw).ok()?;
        v.get(key).cloned()
    }

    /// The validator set a Cosmos SDK application returns from `InitChain`, derived from the
    /// genesis file alone: bonded validators of an exported `staking` genesis (with
    /// `last_validator_powers`) plus `genutil` gentxs (`MsgCreateValidator`), with power
    /// `tokens / power_reduction`, capped at `staking.params.max_validators`.
    ///
    /// This lets a node that skips `InitChain` (state sync) know the genesis validators. Nodes
    /// that do run `InitChain` compare it with the real result.
    pub fn sdk_validators(&self, power_reduction: u128) -> anyhow::Result<Vec<([u8; 32], i64)>> {
        let app: Value = serde_json::from_slice(&self.app_state).context("parsing app_state")?;
        let ed25519_key = |pk: &Value| -> anyhow::Result<[u8; 32]> {
            let kind = pk.get("@type").and_then(Value::as_str).unwrap_or_default();
            if !kind.ends_with("ed25519.PubKey") {
                bail!("unsupported consensus key type {kind}");
            }
            let key = B64.decode(pk.get("key").and_then(Value::as_str).unwrap_or_default())?;
            key.as_slice()
                .try_into()
                .map_err(|_| anyhow!("ed25519 key must be 32 bytes"))
        };
        let amount = |v: Option<&Value>| -> Option<u128> {
            match v? {
                Value::String(s) => s.parse().ok(),
                Value::Number(n) => n.as_u64().map(u128::from),
                _ => None,
            }
        };
        let mut out: Vec<([u8; 32], i64)> = Vec::new();
        let staking = app.get("staking");
        let last_powers: std::collections::HashMap<&str, i64> = staking
            .and_then(|s| s.get("last_validator_powers"))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|p| {
                        Some((p.get("address")?.as_str()?, amount(p.get("power"))? as i64))
                    })
                    .collect()
            })
            .unwrap_or_default();
        for v in staking
            .and_then(|s| s.get("validators"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let power = match v.get("operator_address").and_then(Value::as_str) {
                Some(op) if !last_powers.is_empty() => last_powers.get(op).copied().unwrap_or(0),
                _ if v.get("status").and_then(Value::as_str) == Some("BOND_STATUS_BONDED") => {
                    (amount(v.get("tokens")).unwrap_or(0) / power_reduction) as i64
                }
                _ => 0,
            };
            if power > 0 && !v.get("jailed").and_then(Value::as_bool).unwrap_or(false) {
                out.push((
                    ed25519_key(v.get("consensus_pubkey").unwrap_or(&Value::Null))?,
                    power,
                ));
            }
        }
        for tx in app
            .pointer("/genutil/gen_txs")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            for msg in tx
                .pointer("/body/messages")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let kind = msg.get("@type").and_then(Value::as_str).unwrap_or_default();
                if !kind.ends_with("MsgCreateValidator") {
                    continue;
                }
                let key = ed25519_key(msg.get("pubkey").unwrap_or(&Value::Null))?;
                let power =
                    (amount(msg.pointer("/value/amount")).unwrap_or(0) / power_reduction) as i64;
                if power > 0 {
                    match out.iter_mut().find(|(k, _)| *k == key) {
                        Some(e) => e.1 += power,
                        None => out.push((key, power)),
                    }
                }
            }
        }
        let max = staking
            .and_then(|s| s.pointer("/params/max_validators"))
            .and_then(|v| amount(Some(v)))
            .unwrap_or(100) as usize;
        // Same order as x/staking: power descending, then address ascending.
        out.sort_by(|a, b| b.1.cmp(&a.1).then(address(&a.0).cmp(&address(&b.0))));
        out.truncate(max);
        out.sort();
        Ok(out)
    }

    pub fn init_chain_request(&self) -> pb::RequestInitChain {
        pb::RequestInitChain {
            time: Some(timestamp(self.genesis_time)),
            chain_id: self.chain_id.clone(),
            consensus_params: self.consensus_params.clone(),
            validators: self.validators.clone(),
            app_state_bytes: self.app_state.clone().into(),
            initial_height: self.initial_height,
        }
    }
}

/// An ed25519 validator key in CometBFT's `priv_validator_key.json` format.
#[derive(Clone)]
pub struct ValidatorKey {
    /// 32-byte ed25519 seed (private scalar seed).
    pub seed: [u8; 32],
    /// 32-byte ed25519 public key.
    pub public_key: [u8; 32],
}

#[derive(Deserialize)]
struct RawPrivValidatorKey {
    pub_key: RawPubKey,
    priv_key: RawPubKey,
}

impl ValidatorKey {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        let raw: RawPrivValidatorKey = serde_json::from_slice(&bytes)?;
        if !raw.priv_key.kind.contains("Ed25519") {
            bail!("only ed25519 validator keys are supported");
        }
        let priv_bytes = B64.decode(raw.priv_key.value)?;
        let pub_bytes = B64.decode(raw.pub_key.value)?;
        if priv_bytes.len() != 64 || pub_bytes.len() != 32 {
            bail!("malformed ed25519 key");
        }
        Ok(Self {
            seed: priv_bytes[..32].try_into()?,
            public_key: pub_bytes[..].try_into()?,
        })
    }

    pub fn address(&self) -> [u8; 20] {
        address(&self.public_key)
    }
}

/// A node's p2p identity in CometBFT's `node_key.json` format (ed25519), distinct from the
/// validator (consensus) key.
#[derive(Clone)]
pub struct NodeKey {
    /// 32-byte ed25519 seed.
    pub seed: [u8; 32],
    /// 32-byte ed25519 public key.
    pub public_key: [u8; 32],
}

#[derive(Deserialize)]
struct RawNodeKey {
    priv_key: RawPubKey,
}

impl NodeKey {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        let raw: RawNodeKey = serde_json::from_slice(&bytes)?;
        if !raw.priv_key.kind.contains("Ed25519") {
            bail!("only ed25519 node keys are supported");
        }
        let priv_bytes = B64.decode(raw.priv_key.value)?;
        if priv_bytes.len() != 64 {
            bail!("malformed ed25519 node key");
        }
        Ok(Self {
            seed: priv_bytes[..32].try_into()?,
            public_key: priv_bytes[32..].try_into()?,
        })
    }
}

/// CometBFT validator address: first 20 bytes of SHA-256(pubkey).
pub fn address(public_key: &[u8]) -> [u8; 20] {
    let h = Sha256::digest(public_key);
    h[..20].try_into().expect("20 bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sdk_genesis() {
        let g = br#"{"app_name":"simd","genesis_time":"2026-12-04T10:00:00.123456789Z","chain_id":"test-1","initial_height":1,
          "app_state":{"bank":{"balances":[]}},
          "consensus":{"params":{"block":{"max_bytes":"22020096","max_gas":"-1"},
            "evidence":{"max_age_num_blocks":"100000","max_age_duration":"172800000000000","max_bytes":"1048576"},
            "validator":{"pub_key_types":["ed25519"]},"version":{"app":"0"},"abci":{"vote_extensions_enable_height":"0"}}}}"#;
        let g = Genesis::parse(g).unwrap();
        assert_eq!(g.chain_id, "test-1");
        assert_eq!(g.initial_height, 1);
        assert_eq!(g.app_state, br#"{"bank":{"balances":[]}}"#);
        let p = g.consensus_params.unwrap();
        assert_eq!(p.block.unwrap().max_gas, -1);
        assert_eq!(
            p.evidence.unwrap().max_age_duration.unwrap().seconds,
            172_800
        );
        assert_eq!(timestamp(g.genesis_time).nanos, 123_456_789);
    }
}
