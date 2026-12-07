//! State shared by the executor, the producers, the orchestrator and the RPC extension.

use crate::config::{ChainConfig, EpochConfig, Key, Registry, RegistryTx};
use bytes::Bytes;
use commonware_abci::Driver;
use commonware_codec::{DecodeExt as _, Encode as _};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::broadcast;

const REGISTRY_KEY: &str = "multimmit/registry";

fn config_key(epoch: u64) -> String {
    format!("multimmit/config/{epoch}")
}

/// Epoch arithmetic over ABCI heights. Epochs end at heights divisible by the epoch length, so
/// every SDK snapshot (`snapshot-interval = epoch_length`) is taken at an epoch boundary.
#[derive(Clone)]
pub struct Epochs {
    pub len: u64,
    /// `initial_height - 1`
    pub offset: i64,
}

impl Epochs {
    pub fn new(len: u64, offset: i64) -> Self {
        assert!(len >= 2, "epoch length must be at least 2");
        Self { len, offset }
    }

    /// Last ABCI height of epoch `e`.
    pub fn last(&self, e: u64) -> i64 {
        let base = self.offset.div_euclid(self.len as i64);
        (base + 1 + e as i64) * self.len as i64
    }

    /// First ABCI height of epoch `e`.
    pub fn first(&self, e: u64) -> i64 {
        if e == 0 {
            self.offset + 1
        } else {
            self.last(e - 1) + 1
        }
    }

    /// Epoch containing ABCI height `h` (heights at or below the offset map to epoch 0).
    pub fn epoch_of(&self, h: i64) -> u64 {
        let base = self.offset.div_euclid(self.len as i64);
        let e = (h.max(self.offset + 1) - 1).div_euclid(self.len as i64) - base;
        e.max(0) as u64
    }
}

/// Registry state after executing ABCI height `height`.
#[derive(Clone, Debug, Default)]
pub struct RegistryState {
    pub height: i64,
    pub registry: Registry,
}

impl RegistryState {
    pub fn load(driver: &Driver) -> Option<Self> {
        let b = driver.get_meta(REGISTRY_KEY)?;
        let height = i64::from_be_bytes(b.get(..8)?.try_into().ok()?);
        let registry = Registry::decode(Bytes::copy_from_slice(&b[8..])).ok()?;
        Some(Self { height, registry })
    }

    pub fn persist(&self, driver: &Driver) -> anyhow::Result<()> {
        let mut b = self.height.to_be_bytes().to_vec();
        b.extend_from_slice(&self.registry.encode());
        driver.put_meta(REGISTRY_KEY, &b)
    }
}

/// Pending registry transactions (submitted over RPC or received from peers).
#[derive(Clone)]
pub struct RegistryPool {
    inner: Arc<Mutex<BTreeMap<[u8; 32], RegistryTx>>>,
    gossip: broadcast::Sender<RegistryTx>,
}

impl Default for RegistryPool {
    fn default() -> Self {
        Self {
            inner: Default::default(),
            gossip: broadcast::channel(256).0,
        }
    }
}

impl RegistryPool {
    pub fn add(&self, chain_id: &str, tx: RegistryTx, local: bool) -> Result<[u8; 32], String> {
        if !tx.verify_signature(chain_id) {
            return Err("invalid signature".into());
        }
        let id = tx.id();
        let mut inner = self.inner.lock().unwrap();
        if inner.len() >= 1024 {
            return Err("registry pool full".into());
        }
        if inner.insert(id, tx.clone()).is_none() && local {
            let _ = self.gossip.send(tx);
        }
        Ok(id)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RegistryTx> {
        self.gossip.subscribe()
    }

    /// Transactions that would apply on top of `registry`, in nonce order.
    pub fn candidates(
        &self,
        chain_id: &str,
        registry: &Registry,
        is_validator: impl Fn(&Key) -> bool,
        limit: usize,
    ) -> Vec<RegistryTx> {
        let mut txs: Vec<RegistryTx> = self.inner.lock().unwrap().values().cloned().collect();
        txs.sort_by_key(|t| (t.signer, t.nonce));
        let mut sim = registry.clone();
        let mut out = Vec::new();
        for tx in txs {
            if out.len() >= limit {
                break;
            }
            if sim.apply(chain_id, &tx, &is_validator).is_ok() {
                out.push(tx);
            }
        }
        out
    }

    pub fn prune(&self, registry: &Registry) {
        self.inner
            .lock()
            .unwrap()
            .retain(|_, t| t.nonce > registry.nonces.get(&t.signer).copied().unwrap_or(0));
    }
}

#[derive(Clone)]
pub struct Shared {
    pub driver: Driver,
    pub chain: ChainConfig,
    pub epochs: Epochs,
    pub registry: Arc<Mutex<RegistryState>>,
    pub registry_pool: RegistryPool,
    /// Epoch of the next ABCI block to execute.
    pub current: Arc<AtomicU64>,
}

impl Shared {
    pub fn chain_id(&self) -> String {
        self.driver.chain_id().to_string()
    }

    pub fn current_epoch(&self) -> u64 {
        self.current.load(Ordering::SeqCst)
    }

    pub fn store_config(&self, epoch: u64, config: &EpochConfig) -> anyhow::Result<()> {
        self.driver.put_meta(&config_key(epoch), &config.encode())
    }

    pub fn config(&self, epoch: u64) -> Option<EpochConfig> {
        let b = self.driver.get_meta(&config_key(epoch))?;
        EpochConfig::decode(Bytes::from(b)).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_math() {
        let e = Epochs::new(20, 0);
        assert_eq!((e.first(0), e.last(0)), (1, 20));
        assert_eq!((e.first(1), e.last(1)), (21, 40));
        assert_eq!(e.epoch_of(1), 0);
        assert_eq!(e.epoch_of(20), 0);
        assert_eq!(e.epoch_of(21), 1);
        for h in 1..500 {
            let ep = e.epoch_of(h);
            assert!(e.first(ep) <= h && h <= e.last(ep));
        }
        let e = Epochs::new(20, 7); // initial_height 8: first epoch ends at 20
        assert_eq!((e.first(0), e.last(0)), (8, 20));
        assert_eq!(e.epoch_of(21), 1);
    }
}
