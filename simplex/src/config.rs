//! Consensus configuration that every node must agree on.
//!
//! - [`ChainConfig`]: static parameters from the `"simplex"` section of `genesis.json` (epoch
//!   length, block time, genesis observers and the genesis validators' node keys). The Cosmos SDK
//!   ignores unknown top-level genesis sections, so they travel with the chain's genesis file.
//! - [`Registry`]: the on-chain *consensus registry*, updated by [`RegistryTx`]s that proposers
//!   include in blocks. It binds validators' consensus keys to their p2p (node) keys and holds the
//!   set of observers (full nodes) allowed on the network, added/removed by current validators.
//! - [`EpochConfig`]: everything needed to run an epoch - the stake-weighted validator set and the
//!   registry - certified at each epoch boundary (see [`crate::transition`]) so that light clients
//!   and state-syncing nodes can follow validator-set changes from genesis.

use bytes::{BufMut, Bytes};
use commonware_abci::{Genesis, Validator};
use commonware_codec::{
    Buf, Encode as _, EncodeSize, Error, RangeCfg, Read, ReadExt, Write, varint::UInt,
};
use commonware_cryptography::{Signer as _, Verifier as _, ed25519};
use commonware_utils::ordered::Set;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A 32-byte ed25519 public key.
pub type Key = [u8; 32];

/// Bounds for decoding.
pub const MAX_VALIDATORS: usize = 1024;
pub const MAX_OBSERVERS: usize = 1024;
pub const MAX_BINDINGS: usize = 4096;
pub const MAX_REGISTRY_TXS: usize = 64;

/// Signature namespace for registry transactions.
const REGISTRY_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_SIMPLEX_REGISTRY_";

pub fn decode_hex_key(s: &str) -> anyhow::Result<Key> {
    let b = hex::decode(s.trim().trim_start_matches("0x"))?;
    b.as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("key must be 32 bytes"))
}

pub fn to_public(key: &Key) -> anyhow::Result<ed25519::PublicKey> {
    use commonware_codec::DecodeExt as _;
    ed25519::PublicKey::decode(Bytes::copy_from_slice(key))
        .map_err(|e| anyhow::anyhow!("invalid ed25519 key: {e:?}"))
}

pub fn key_bytes(pk: &ed25519::PublicKey) -> Key {
    pk.as_ref()
        .try_into()
        .expect("ed25519 public key is 32 bytes")
}

/// Parameters from the `"simplex"` section of genesis.json.
#[derive(Clone, Debug)]
pub struct ChainConfig {
    /// Blocks per epoch (validator-set changes take effect at epoch boundaries).
    pub epoch_length: u64,
    /// Target interval between blocks.
    pub block_time_ms: u64,
    /// Node keys of full nodes allowed on the network from genesis.
    pub observers: Vec<Key>,
    /// Node (p2p) keys of genesis validators: consensus key -> node key.
    pub node_keys: Vec<(Key, Key)>,
    /// Tokens per unit of voting power (`sdk.DefaultPowerReduction` = 10^6).
    pub power_reduction: u64,
    /// Explicit genesis validator set (consensus key, power). Only needed if the app's genesis
    /// validators cannot be derived from its genesis state (see [`Genesis::sdk_validators`]).
    pub genesis_validators: Option<Vec<(Key, u64)>>,
}

impl Default for ChainConfig {
    fn default() -> Self {
        Self {
            epoch_length: 100,
            block_time_ms: 1000,
            observers: Vec::new(),
            node_keys: Vec::new(),
            power_reduction: 1_000_000,
            genesis_validators: None,
        }
    }
}

fn as_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

impl ChainConfig {
    pub fn from_genesis(genesis: &Genesis) -> anyhow::Result<Self> {
        let mut cfg = Self::default();
        let Some(section) = genesis.section("simplex") else {
            return Ok(cfg);
        };
        if let Some(v) = section.get("epoch_length").and_then(as_u64) {
            cfg.epoch_length = v;
        }
        if let Some(v) = section.get("block_time_ms").and_then(as_u64) {
            cfg.block_time_ms = v;
        }
        if let Some(list) = section.get("observers").and_then(Value::as_array) {
            for o in list {
                let s = o
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("observer must be hex"))?;
                cfg.observers.push(decode_hex_key(s)?);
            }
        }
        if let Some(map) = section.get("node_keys").and_then(Value::as_object) {
            for (consensus, node) in map {
                let node = node
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("node key must be hex"))?;
                cfg.node_keys
                    .push((decode_hex_key(consensus)?, decode_hex_key(node)?));
            }
        }
        if let Some(v) = section.get("power_reduction").and_then(as_u64) {
            cfg.power_reduction = v.max(1);
        }
        if let Some(map) = section.get("genesis_validators").and_then(Value::as_object) {
            let mut vals = Vec::new();
            for (k, p) in map {
                let p = as_u64(p).ok_or_else(|| anyhow::anyhow!("invalid genesis power"))?;
                vals.push((decode_hex_key(k)?, p));
            }
            cfg.genesis_validators = Some(vals);
        }
        anyhow::ensure!(
            cfg.epoch_length >= 2,
            "simplex.epoch_length must be at least 2"
        );
        Ok(cfg)
    }

    /// Configuration of epoch 0 derived from the genesis file alone (no `InitChain`): the trust
    /// root of state sync.
    pub fn genesis_config(&self, genesis: &Genesis) -> anyhow::Result<EpochConfig> {
        let validators: Vec<Validator> = match &self.genesis_validators {
            Some(v) => v
                .iter()
                .map(|(k, p)| Validator::new(*k, *p as i64))
                .collect(),
            None => genesis
                .sdk_validators(self.power_reduction as u128)?
                .into_iter()
                .map(|(k, p)| Validator::new(k, p))
                .collect(),
        };
        anyhow::ensure!(
            !validators.is_empty(),
            "no validators derivable from genesis"
        );
        Ok(EpochConfig::new(&validators, self.genesis_registry()))
    }

    /// Registry state at genesis.
    pub fn genesis_registry(&self) -> Registry {
        Registry {
            bindings: self.node_keys.iter().copied().collect(),
            observers: self.observers.iter().copied().collect(),
            nonces: BTreeMap::new(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------------------------

/// A registry operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Bind the signer's consensus key to a p2p node key.
    BindNodeKey(Key),
    /// Allow a full node on the network (signer must be a current validator).
    AddObserver(Key),
    /// Remove a full node (signer must be a current validator).
    RemoveObserver(Key),
}

impl Write for Action {
    fn write(&self, buf: &mut impl BufMut) {
        let (tag, key) = match self {
            Self::BindNodeKey(k) => (0u8, k),
            Self::AddObserver(k) => (1u8, k),
            Self::RemoveObserver(k) => (2u8, k),
        };
        tag.write(buf);
        key.write(buf);
    }
}

impl EncodeSize for Action {
    fn encode_size(&self) -> usize {
        1 + 32
    }
}

impl Read for Action {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let tag = u8::read(buf)?;
        let key = <[u8; 32]>::read(buf)?;
        match tag {
            0 => Ok(Self::BindNodeKey(key)),
            1 => Ok(Self::AddObserver(key)),
            2 => Ok(Self::RemoveObserver(key)),
            _ => Err(Error::InvalidEnum(tag)),
        }
    }
}

/// A registry transaction, signed by a consensus key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryTx {
    /// Consensus (validator) key of the signer.
    pub signer: Key,
    /// Must be exactly one more than the signer's last registry nonce (replay protection).
    pub nonce: u64,
    pub action: Action,
    pub signature: ed25519::Signature,
}

fn registry_namespace(chain_id: &str) -> Vec<u8> {
    commonware_utils::union(REGISTRY_NAMESPACE, chain_id.as_bytes())
}

fn signing_payload(signer: &Key, nonce: u64, action: &Action) -> Vec<u8> {
    let mut b = Vec::new();
    signer.write(&mut b);
    UInt(nonce).write(&mut b);
    action.write(&mut b);
    b
}

impl RegistryTx {
    pub fn sign(chain_id: &str, key: &ed25519::PrivateKey, nonce: u64, action: Action) -> Self {
        let signer = key_bytes(&key.public_key());
        let signature = key.sign(
            &registry_namespace(chain_id),
            &signing_payload(&signer, nonce, &action),
        );
        Self {
            signer,
            nonce,
            action,
            signature,
        }
    }

    pub fn verify_signature(&self, chain_id: &str) -> bool {
        let Ok(pk) = to_public(&self.signer) else {
            return false;
        };
        pk.verify(
            &registry_namespace(chain_id),
            &signing_payload(&self.signer, self.nonce, &self.action),
            &self.signature,
        )
    }

    pub fn id(&self) -> [u8; 32] {
        use commonware_cryptography::{Hasher as _, Sha256};
        let d = Sha256::hash(&[&self.encode()]);
        d.as_ref().try_into().unwrap()
    }
}

impl Write for RegistryTx {
    fn write(&self, buf: &mut impl BufMut) {
        self.signer.write(buf);
        UInt(self.nonce).write(buf);
        self.action.write(buf);
        self.signature.write(buf);
    }
}

impl EncodeSize for RegistryTx {
    fn encode_size(&self) -> usize {
        32 + UInt(self.nonce).encode_size()
            + self.action.encode_size()
            + self.signature.encode_size()
    }
}

impl Read for RegistryTx {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        Ok(Self {
            signer: <[u8; 32]>::read(buf)?,
            nonce: UInt::read(buf)?.into(),
            action: Action::read(buf)?,
            signature: ed25519::Signature::read(buf)?,
        })
    }
}

/// On-chain consensus registry (deterministic: derived only from finalized blocks).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Registry {
    /// Consensus key -> node (p2p) key.
    pub bindings: BTreeMap<Key, Key>,
    /// Node keys of full nodes allowed on the network.
    pub observers: BTreeSet<Key>,
    /// Last registry nonce used by each consensus key.
    pub nonces: BTreeMap<Key, u64>,
}

impl Registry {
    /// Validate (without applying) a transaction. `is_validator` tells whether a consensus key is
    /// a member of the current epoch.
    pub fn check(
        &self,
        chain_id: &str,
        tx: &RegistryTx,
        is_validator: impl Fn(&Key) -> bool,
    ) -> Result<(), &'static str> {
        if !tx.verify_signature(chain_id) {
            return Err("invalid signature");
        }
        let last = self.nonces.get(&tx.signer).copied().unwrap_or(0);
        if tx.nonce != last + 1 {
            return Err("invalid nonce");
        }
        match &tx.action {
            Action::BindNodeKey(node) => {
                if self
                    .bindings
                    .iter()
                    .any(|(c, n)| n == node && *c != tx.signer)
                {
                    return Err("node key already bound to another validator");
                }
                if self.bindings.len() >= MAX_BINDINGS && !self.bindings.contains_key(&tx.signer) {
                    return Err("registry full");
                }
            }
            Action::AddObserver(_) | Action::RemoveObserver(_) => {
                if !is_validator(&tx.signer) {
                    return Err("signer is not a validator of the current epoch");
                }
                if matches!(tx.action, Action::AddObserver(_))
                    && self.observers.len() >= MAX_OBSERVERS
                {
                    return Err("too many observers");
                }
            }
        }
        Ok(())
    }

    /// Apply a transaction if valid. Returns whether it was applied.
    pub fn apply(
        &mut self,
        chain_id: &str,
        tx: &RegistryTx,
        is_validator: impl Fn(&Key) -> bool,
    ) -> Result<(), &'static str> {
        self.check(chain_id, tx, is_validator)?;
        self.nonces.insert(tx.signer, tx.nonce);
        match tx.action {
            Action::BindNodeKey(node) => {
                self.bindings.insert(tx.signer, node);
            }
            Action::AddObserver(node) => {
                self.observers.insert(node);
            }
            Action::RemoveObserver(node) => {
                self.observers.remove(&node);
            }
        }
        Ok(())
    }
}

fn write_keys<'a>(buf: &mut impl BufMut, keys: impl ExactSizeIterator<Item = &'a Key>) {
    UInt(keys.len() as u32).write(buf);
    for k in keys {
        k.write(buf);
    }
}

fn read_len(buf: &mut impl Buf, max: usize) -> Result<usize, Error> {
    let n: u32 = UInt::read(buf)?.into();
    let n = n as usize;
    if n > max {
        return Err(Error::InvalidLength(n));
    }
    Ok(n)
}

impl Write for Registry {
    fn write(&self, buf: &mut impl BufMut) {
        UInt(self.bindings.len() as u32).write(buf);
        for (c, n) in &self.bindings {
            c.write(buf);
            n.write(buf);
        }
        write_keys(buf, self.observers.iter());
        UInt(self.nonces.len() as u32).write(buf);
        for (k, n) in &self.nonces {
            k.write(buf);
            UInt(*n).write(buf);
        }
    }
}

impl EncodeSize for Registry {
    fn encode_size(&self) -> usize {
        let mut b = Vec::new();
        self.write(&mut b);
        b.len()
    }
}

impl Read for Registry {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let mut r = Self::default();
        for _ in 0..read_len(buf, MAX_BINDINGS)? {
            let c = <[u8; 32]>::read(buf)?;
            let n = <[u8; 32]>::read(buf)?;
            r.bindings.insert(c, n);
        }
        for _ in 0..read_len(buf, MAX_OBSERVERS)? {
            r.observers.insert(<[u8; 32]>::read(buf)?);
        }
        for _ in 0..read_len(buf, MAX_BINDINGS)? {
            let k = <[u8; 32]>::read(buf)?;
            let n: u64 = UInt::read(buf)?.into();
            r.nonces.insert(k, n);
        }
        Ok(r)
    }
}

// ---------------------------------------------------------------------------------------------
// Epoch configuration
// ---------------------------------------------------------------------------------------------

/// Configuration of one epoch: the state after the previous epoch's last block, certified by the
/// [`Transition`](crate::transition::Transition) in the epoch's first block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpochConfig {
    /// App validator set (consensus key, voting power > 0), sorted by key.
    pub validators: Vec<(Key, u64)>,
    /// Registry state at the snapshot height.
    pub registry: Registry,
}

/// Simplex participants derived from an [`EpochConfig`].
#[derive(Clone, Debug)]
pub struct Members {
    /// Participant identities: node (p2p) keys, sorted.
    pub participants: Set<ed25519::PublicKey>,
    /// Consensus (signing) keys, aligned with `participants`.
    pub consensus: Vec<Key>,
    /// Voting power, aligned with `participants`.
    pub powers: Vec<u64>,
    /// Peers allowed to follow the chain without voting: observers and registered node keys of
    /// non-validators (e.g. validators-to-be).
    pub observers: Set<ed25519::PublicKey>,
}

impl Members {
    pub fn total_power(&self) -> u64 {
        self.powers.iter().sum()
    }

    pub fn consensus_of(&self, node: &ed25519::PublicKey) -> Option<Key> {
        self.participants.position(node).map(|i| self.consensus[i])
    }
}

impl EpochConfig {
    pub fn new(validators: &[Validator], registry: Registry) -> Self {
        let mut validators: Vec<(Key, u64)> = validators
            .iter()
            .filter(|v| v.power > 0)
            .map(|v| (v.public_key, v.power as u64))
            .collect();
        validators.sort();
        Self {
            validators,
            registry,
        }
    }

    /// App validators as the driver represents them.
    pub fn app_validators(&self) -> Vec<Validator> {
        self.validators
            .iter()
            .map(|(k, p)| Validator::new(*k, *p as i64))
            .collect()
    }

    /// Derive participants. A validator's identity is its bound node key; it falls back to its
    /// consensus key if unbound or if the bound key collides with another member's identity.
    pub fn members(&self) -> anyhow::Result<Members> {
        let unbound: BTreeSet<Key> = self
            .validators
            .iter()
            .filter(|(c, _)| !self.registry.bindings.contains_key(c))
            .map(|(c, _)| *c)
            .collect();
        let mut used = BTreeSet::new();
        let mut entries = Vec::new();
        for (c, power) in &self.validators {
            let node = match self.registry.bindings.get(c) {
                Some(n) if !unbound.contains(n) && !used.contains(n) => *n,
                _ => *c,
            };
            anyhow::ensure!(used.insert(node), "duplicate participant identity");
            entries.push((node, *c, *power));
        }
        anyhow::ensure!(!entries.is_empty(), "empty validator set");
        entries.sort();
        let participants = Set::from_iter_dedup(
            entries
                .iter()
                .map(|(n, _, _)| to_public(n))
                .collect::<anyhow::Result<Vec<_>>>()?,
        );
        let observers = self
            .registry
            .observers
            .iter()
            .chain(self.registry.bindings.values())
            .filter(|k| !used.contains(*k))
            .filter_map(|k| to_public(k).ok());
        Ok(Members {
            participants,
            consensus: entries.iter().map(|(_, c, _)| *c).collect(),
            powers: entries.iter().map(|(_, _, p)| *p).collect(),
            observers: Set::from_iter_dedup(observers),
        })
    }
}

impl Write for EpochConfig {
    fn write(&self, buf: &mut impl BufMut) {
        UInt(self.validators.len() as u32).write(buf);
        for (k, p) in &self.validators {
            k.write(buf);
            UInt(*p).write(buf);
        }
        self.registry.write(buf);
    }
}

impl EncodeSize for EpochConfig {
    fn encode_size(&self) -> usize {
        let mut b = Vec::new();
        self.write(&mut b);
        b.len()
    }
}

impl Read for EpochConfig {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let mut validators = Vec::new();
        for _ in 0..read_len(buf, MAX_VALIDATORS)? {
            let k = <[u8; 32]>::read(buf)?;
            let p: u64 = UInt::read(buf)?.into();
            validators.push((k, p));
        }
        Ok(Self {
            validators,
            registry: Registry::read(buf)?,
        })
    }
}

/// Upper bound of an encoded [`EpochConfig`].
pub const MAX_EPOCH_CONFIG_SIZE: usize = 5
    + MAX_VALIDATORS * (32 + 10)
    + 5
    + MAX_BINDINGS * 64
    + 5
    + MAX_OBSERVERS * 32
    + 5
    + MAX_BINDINGS * (32 + 10);

/// Upper bound of an encoded [`RegistryTx`].
pub const MAX_REGISTRY_TX_SIZE: usize = 32 + 10 + 33 + 64;

#[allow(dead_code)]
fn _assert_bounds() {
    let _ = RangeCfg::<usize>::new(0..=MAX_REGISTRY_TXS);
}

#[cfg(test)]
mod tests {
    use super::*;
    use commonware_codec::DecodeExt as _;

    #[test]
    fn registry_rules_and_codec() {
        let v = ed25519::PrivateKey::from_seed(1);
        let other = ed25519::PrivateKey::from_seed(2);
        let vk = key_bytes(&v.public_key());
        let mut r = Registry::default();
        let node = [7u8; 32];
        let bind = RegistryTx::sign("c", &v, 1, Action::BindNodeKey(node));
        assert!(r.apply("c", &bind, |_| false).is_ok());
        // replay rejected
        assert_eq!(r.apply("c", &bind, |_| false), Err("invalid nonce"));
        // wrong chain rejected
        let obs = RegistryTx::sign("c", &v, 2, Action::AddObserver([9; 32]));
        assert_eq!(r.check("d", &obs, |_| true), Err("invalid signature"));
        // only validators may add observers
        assert!(r.check("c", &obs, |_| false).is_err());
        assert!(r.apply("c", &obs, |k| *k == vk).is_ok());
        // node key cannot be stolen
        let steal = RegistryTx::sign("c", &other, 1, Action::BindNodeKey(node));
        assert!(r.check("c", &steal, |_| true).is_err());

        let cfg = EpochConfig {
            validators: vec![(vk, 10)],
            registry: r.clone(),
        };
        let dec = EpochConfig::decode(cfg.encode()).unwrap();
        assert_eq!(cfg, dec);
        let tx = RegistryTx::decode(obs.encode()).unwrap();
        assert_eq!(tx, obs);
        assert!(tx.encode().len() <= MAX_REGISTRY_TX_SIZE);
    }
}
