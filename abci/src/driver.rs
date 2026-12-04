//! Consensus-agnostic ABCI driver.
//!
//! [`Driver`] owns the three ABCI connections CometBFT would normally open (consensus, mempool,
//! query), performs the startup handshake (`Info` / `InitChain`), runs a simple mempool backed by
//! `CheckTx`, and exposes the four hooks any consensus engine needs:
//!
//! - [`Driver::build_proposal`]: select transactions for a new block (`PrepareProposal`).
//! - [`Driver::process_proposal`]: validate a proposed block (`ProcessProposal`).
//! - [`Driver::finalize`]: execute a *finalized* block (`FinalizeBlock` + `Commit`).
//! - [`Driver::query`] / [`Driver::submit_tx`]: serve clients (used by the RPC server).
//!
//! The consensus engine is only responsible for ordering opaque blocks of transactions; it never
//! needs to understand the state machine.

use crate::{
    client::Client,
    genesis::{Genesis, address},
    proto::{abci as pb, crypto, types},
};
use anyhow::{Context as _, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex, RwLock},
    time::Duration,
};
use tendermint_proto::google;
use time::OffsetDateTime;
use tokio::sync::{Mutex, broadcast, watch};
use tracing::{debug, info, warn};

/// SHA-256 transaction hash (CometBFT's tx hash).
pub type TxHash = [u8; 32];

pub fn tx_hash(tx: &[u8]) -> TxHash {
    Sha256::digest(tx).into()
}

/// Driver configuration.
#[derive(Clone, Debug)]
pub struct Config {
    /// ABCI application address (`tcp://127.0.0.1:26658` or `unix:///path/to.sock`).
    pub abci_addr: String,
    /// Parsed genesis document.
    pub genesis: Genesis,
    /// Directory where the driver persists its small amount of state (validator set).
    pub data_dir: PathBuf,
    /// Upper bound on transactions per block (in addition to consensus params `block.max_bytes`).
    pub max_block_txs: usize,
    /// Upper bound on block size in bytes (in addition to consensus params `block.max_bytes`).
    pub max_block_bytes: usize,
    /// Upper bound on the size of a single transaction.
    pub max_tx_bytes: usize,
    /// Maximum number of pending transactions held in the mempool.
    pub mempool_size: usize,
    /// How long to wait for the ABCI application to become reachable.
    pub connect_timeout: Duration,
    /// Number of executed blocks kept in memory for RPC queries.
    pub retain_blocks: usize,
}

/// A member of the (static) validator set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Validator {
    pub public_key: [u8; 32],
    pub power: i64,
    pub address: [u8; 20],
}

#[derive(Serialize, Deserialize)]
struct StoredValidator {
    pub_key: String,
    power: i64,
}

/// Committed chain state.
#[derive(Clone, Debug, Default)]
pub struct ChainState {
    /// Last height committed by the application (`initial_height - 1` before the first block).
    pub height: i64,
    pub app_hash: Bytes,
    pub block_hash: [u8; 32],
    pub time_ms: u64,
}

/// Context of a block being proposed or verified.
#[derive(Clone, Debug)]
pub struct ProposalContext {
    /// ABCI height of the block.
    pub height: i64,
    /// Block time (unix milliseconds).
    pub time_ms: u64,
    /// ed25519 public key of the proposer.
    pub proposer: [u8; 32],
    /// Hash of the parent block (as assigned by the consensus engine).
    pub parent_hash: [u8; 32],
    /// Hash of the block itself (verification only).
    pub hash: Option<[u8; 32]>,
}

/// A block that consensus has finalized and that must be executed.
#[derive(Clone, Debug)]
pub struct FinalizedBlock {
    pub height: i64,
    pub time_ms: u64,
    pub hash: [u8; 32],
    pub proposer: [u8; 32],
    pub txs: Vec<Bytes>,
}

/// Execution record of a committed block (served over RPC).
#[derive(Clone, Debug)]
pub struct BlockRecord {
    pub height: i64,
    pub hash: [u8; 32],
    pub parent_hash: [u8; 32],
    pub time_ms: u64,
    pub proposer: [u8; 32],
    pub txs: Vec<Bytes>,
    pub result: pb::ResponseFinalizeBlock,
    pub app_hash: Bytes,
}

#[derive(Default)]
struct Store {
    blocks: BTreeMap<i64, Arc<BlockRecord>>,
    txs: HashMap<TxHash, (i64, u32)>,
}

#[derive(Default)]
struct Mempool {
    queue: VecDeque<(TxHash, Bytes)>,
    index: HashSet<TxHash>,
}

struct Inner {
    consensus: Client,
    mempool_conn: Client,
    query_conn: Client,
    config: Config,
    validators: RwLock<Vec<Validator>>,
    max_block_bytes: RwLock<usize>,
    state: watch::Sender<ChainState>,
    mempool: Mutex<Mempool>,
    store: StdMutex<Store>,
    exec_lock: Mutex<()>,
    gossip: broadcast::Sender<Bytes>,
}

/// Handle to the ABCI application (cheap to clone).
#[derive(Clone)]
pub struct Driver {
    inner: Arc<Inner>,
}

fn ms_to_timestamp(ms: u64) -> google::protobuf::Timestamp {
    google::protobuf::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

impl Driver {
    /// Connect to the application and run the ABCI handshake (`Info`, then `InitChain` if the
    /// application has no state yet).
    pub async fn connect(config: Config) -> anyhow::Result<Self> {
        let t = config.connect_timeout;
        let consensus = Client::connect("consensus", &config.abci_addr, t).await?;
        let mempool_conn = Client::connect("mempool", &config.abci_addr, t).await?;
        let query_conn = Client::connect("query", &config.abci_addr, t).await?;
        std::fs::create_dir_all(&config.data_dir)?;

        let info = consensus
            .info(pb::RequestInfo {
                version: "0.38.17".into(),
                block_version: 11,
                p2p_version: 8,
                abci_version: "2.0.0".into(),
            })
            .await?;
        info!(
            app = info.data,
            version = info.version,
            last_height = info.last_block_height,
            app_hash = hex::encode_upper(&info.last_block_app_hash),
            "ABCI handshake"
        );

        let genesis = &config.genesis;
        let validators_path = config.data_dir.join("validators.json");
        let mut max_block_bytes = config.max_block_bytes;
        if let Some(p) = genesis
            .consensus_params
            .as_ref()
            .and_then(|p| p.block.as_ref())
            && p.max_bytes > 0
        {
            max_block_bytes = max_block_bytes.min(p.max_bytes as usize);
        }

        let (state, validators) = if info.last_block_height == 0 {
            let req = genesis.init_chain_request();
            let res = consensus
                .init_chain(req.clone())
                .await
                .context("InitChain")?;
            if let Some(p) = res.consensus_params.as_ref().and_then(|p| p.block.as_ref())
                && p.max_bytes > 0
            {
                max_block_bytes = max_block_bytes.min(p.max_bytes as usize);
            }
            let updates = if res.validators.is_empty() {
                req.validators
            } else {
                res.validators
            };
            let validators = updates
                .iter()
                .filter(|u| u.power > 0)
                .map(validator_from_update)
                .collect::<anyhow::Result<Vec<_>>>()?;
            if validators.is_empty() {
                bail!("InitChain produced an empty validator set");
            }
            let stored: Vec<_> = validators
                .iter()
                .map(|v| StoredValidator {
                    pub_key: B64.encode(v.public_key),
                    power: v.power,
                })
                .collect();
            std::fs::write(&validators_path, serde_json::to_vec_pretty(&stored)?)?;
            info!(
                chain_id = genesis.chain_id,
                validators = validators.len(),
                app_hash = hex::encode_upper(&res.app_hash),
                "InitChain complete"
            );
            let state = ChainState {
                height: genesis.initial_height - 1,
                app_hash: res.app_hash,
                block_hash: [0; 32],
                time_ms: (genesis.genesis_time.unix_timestamp_nanos() / 1_000_000) as u64,
            };
            (state, validators)
        } else {
            let raw = std::fs::read(&validators_path).with_context(|| {
                format!(
                    "application is at height {} but {} is missing",
                    info.last_block_height,
                    validators_path.display()
                )
            })?;
            let stored: Vec<StoredValidator> = serde_json::from_slice(&raw)?;
            let validators = stored
                .iter()
                .map(|s| {
                    let pk: [u8; 32] = B64.decode(&s.pub_key)?[..].try_into()?;
                    Ok(Validator {
                        public_key: pk,
                        power: s.power,
                        address: address(&pk),
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let state = ChainState {
                height: info.last_block_height,
                app_hash: info.last_block_app_hash,
                block_hash: [0; 32],
                time_ms: 0,
            };
            (state, validators)
        };

        let (state_tx, _) = watch::channel(state);
        Ok(Self {
            inner: Arc::new(Inner {
                consensus,
                mempool_conn,
                query_conn,
                validators: RwLock::new(validators),
                max_block_bytes: RwLock::new(max_block_bytes),
                state: state_tx,
                mempool: Mutex::new(Mempool::default()),
                store: StdMutex::new(Store::default()),
                exec_lock: Mutex::new(()),
                gossip: broadcast::channel(4096).0,
                config,
            }),
        })
    }

    pub fn genesis(&self) -> &Genesis {
        &self.inner.config.genesis
    }

    pub fn chain_id(&self) -> &str {
        &self.inner.config.genesis.chain_id
    }

    /// The validator set returned by `InitChain`. Consensus engines use it as their participant set.
    pub fn validators(&self) -> Vec<Validator> {
        self.inner.validators.read().unwrap().clone()
    }

    pub fn state(&self) -> ChainState {
        self.inner.state.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<ChainState> {
        self.inner.state.subscribe()
    }

    pub fn max_block_bytes(&self) -> usize {
        *self.inner.max_block_bytes.read().unwrap()
    }

    pub fn max_block_txs(&self) -> usize {
        self.inner.config.max_block_txs
    }

    pub fn max_tx_bytes(&self) -> usize {
        self.inner.config.max_tx_bytes
    }

    /// Wait (up to `timeout`) until the application has committed `height`.
    pub async fn wait_for_height(&self, height: i64, timeout: Duration) -> bool {
        let mut rx = self.subscribe();
        let wait = rx.wait_for(|s| s.height >= height);
        matches!(tokio::time::timeout(timeout, wait).await, Ok(Ok(_)))
    }

    fn validators_hash(&self) -> Bytes {
        let mut h = Sha256::new();
        for v in self.inner.validators.read().unwrap().iter() {
            h.update(v.public_key);
            h.update(v.power.to_be_bytes());
        }
        Bytes::copy_from_slice(&h.finalize())
    }

    /// Whether the application state is exactly at the parent of the block described by `ctx`.
    fn is_at_parent(&self, ctx: &ProposalContext) -> bool {
        let s = self.state();
        s.height == ctx.height - 1
            && (s.block_hash == ctx.parent_hash || s.block_hash == [0; 32]/* genesis / restart */)
    }

    /// Wait (up to `wait`) for the parent of `ctx` to be committed, then take the execution lock.
    ///
    /// `PrepareProposal`/`ProcessProposal` must never interleave with an in-flight
    /// `FinalizeBlock`/`Commit` pair: the Cosmos SDK's optimistic execution starts executing the
    /// proposal on `ProcessProposal` and would clobber the state of the block being finalized.
    /// Returns `None` if the app is not exactly at the parent.
    async fn lock_at_parent(
        &self,
        ctx: &ProposalContext,
        wait: Duration,
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.wait_for_height(ctx.height - 1, wait).await;
        let guard = self.inner.exec_lock.lock().await;
        self.is_at_parent(ctx).then_some(guard)
    }

    /// Commit info for the block at `height` (votes on `height - 1`).
    ///
    /// Simplex finalization certificates are not threaded through to the app yet, so every
    /// validator is reported as having signed (`BlockIdFlag::Commit`). This must be a pure function
    /// of `height` so that `ProcessProposal` and `FinalizeBlock` see identical inputs.
    fn last_commit(&self, height: i64) -> pb::CommitInfo {
        if height <= self.genesis().initial_height {
            return pb::CommitInfo::default();
        }
        pb::CommitInfo {
            round: 0,
            votes: self
                .validators()
                .iter()
                .map(|v| pb::VoteInfo {
                    validator: Some(pb::Validator {
                        address: Bytes::copy_from_slice(&v.address),
                        power: v.power,
                    }),
                    block_id_flag: types::BlockIdFlag::Commit as i32,
                })
                .collect(),
        }
    }

    // ----------------------------------------------------------------------------------------
    // Proposal hooks
    // ----------------------------------------------------------------------------------------

    /// Build the transaction list of a new block.
    ///
    /// Transactions are reaped from the local mempool (skipping `exclude`, typically the
    /// transactions of not-yet-executed ancestors). If the application state is at the parent of
    /// the new block (waiting up to `wait` for it to catch up), they are passed through
    /// `PrepareProposal` so the application can reorder/filter them.
    pub async fn build_proposal(
        &self,
        ctx: &ProposalContext,
        exclude: &HashSet<TxHash>,
        wait: Duration,
    ) -> Vec<Bytes> {
        let max_bytes = self.max_block_bytes();
        let max_txs = self.max_block_txs();
        let txs = self.reap(max_bytes, max_txs, exclude).await;
        let Some(_guard) = self.lock_at_parent(ctx, wait).await else {
            debug!(
                height = ctx.height,
                "app not at parent, skipping PrepareProposal"
            );
            return txs;
        };
        let req = pb::RequestPrepareProposal {
            max_tx_bytes: max_bytes as i64,
            txs: txs.clone(),
            local_last_commit: Some(pb::ExtendedCommitInfo::default()),
            misbehavior: vec![],
            height: ctx.height,
            time: Some(ms_to_timestamp(ctx.time_ms)),
            next_validators_hash: self.validators_hash(),
            proposer_address: Bytes::copy_from_slice(&address(&ctx.proposer)),
        };
        match self.inner.consensus.prepare_proposal(req).await {
            Ok(res) => {
                // Enforce our own limits regardless of what the app returned.
                let mut out = Vec::new();
                let mut size = 0;
                for tx in res.txs {
                    if out.len() >= max_txs || size + tx.len() > max_bytes {
                        break;
                    }
                    if tx.len() > self.max_tx_bytes() {
                        continue;
                    }
                    size += tx.len();
                    out.push(tx);
                }
                out
            }
            Err(err) => {
                warn!(?err, "PrepareProposal failed, proposing reaped txs");
                txs
            }
        }
    }

    /// Validate a proposed block with `ProcessProposal`.
    ///
    /// Returns `Ok(true)` if the app accepted the block or if the app is not at the block's parent
    /// (after waiting up to `wait`), in which case only consensus-level checks apply.
    pub async fn process_proposal(
        &self,
        ctx: &ProposalContext,
        txs: &[Bytes],
        wait: Duration,
    ) -> anyhow::Result<bool> {
        let Some(_guard) = self.lock_at_parent(ctx, wait).await else {
            debug!(
                height = ctx.height,
                "app not at parent, skipping ProcessProposal"
            );
            return Ok(true);
        };
        let req = pb::RequestProcessProposal {
            txs: txs.to_vec(),
            // Must be identical to what `finalize` sends: the SDK's optimistic execution runs
            // the block with the ProcessProposal request and reuses the result in FinalizeBlock.
            proposed_last_commit: Some(self.last_commit(ctx.height)),
            misbehavior: vec![],
            hash: Bytes::copy_from_slice(&ctx.hash.unwrap_or_default()),
            height: ctx.height,
            time: Some(ms_to_timestamp(ctx.time_ms)),
            next_validators_hash: self.validators_hash(),
            proposer_address: Bytes::copy_from_slice(&address(&ctx.proposer)),
        };
        let res = self.inner.consensus.process_proposal(req).await?;
        // ProposalStatus: 0 = UNKNOWN, 1 = ACCEPT, 2 = REJECT
        Ok(res.status == 1)
    }

    // ----------------------------------------------------------------------------------------
    // Execution
    // ----------------------------------------------------------------------------------------

    /// Execute a finalized block (`FinalizeBlock` + `Commit`).
    ///
    /// Idempotent: blocks at or below the committed height are ignored (consensus engines may
    /// deliver finalized blocks more than once, e.g. after a restart).
    pub async fn finalize(&self, block: FinalizedBlock) -> anyhow::Result<()> {
        let _guard = self.inner.exec_lock.lock().await;
        let prev = self.state();
        if block.height <= prev.height {
            debug!(height = block.height, "block already executed");
            return Ok(());
        }
        if block.height != prev.height + 1 {
            bail!(
                "non-contiguous finalized block: app at {}, got {}",
                prev.height,
                block.height
            );
        }

        let req = pb::RequestFinalizeBlock {
            txs: block.txs.clone(),
            decided_last_commit: Some(self.last_commit(block.height)),
            misbehavior: vec![],
            hash: Bytes::copy_from_slice(&block.hash),
            height: block.height,
            time: Some(ms_to_timestamp(block.time_ms)),
            next_validators_hash: self.validators_hash(),
            proposer_address: Bytes::copy_from_slice(&address(&block.proposer)),
        };
        let result = self
            .inner
            .consensus
            .finalize_block(req)
            .await
            .with_context(|| format!("FinalizeBlock at height {}", block.height))?;
        if result.tx_results.len() != block.txs.len() {
            warn!(
                height = block.height,
                txs = block.txs.len(),
                results = result.tx_results.len(),
                "tx result count mismatch"
            );
        }
        // Like CometBFT, hold the mempool lock across Commit and the recheck: Commit resets the
        // app's CheckTx state, and a CheckTx slipping in before pending txs are re-applied would
        // see stale sequence numbers.
        let mut mempool = self.inner.mempool.lock().await;
        let commit = self
            .inner
            .consensus
            .commit()
            .await
            .with_context(|| format!("Commit at height {}", block.height))?;

        if !result.validator_updates.is_empty() {
            warn!(
                height = block.height,
                updates = result.validator_updates.len(),
                "validator updates are not applied (static consensus participant set)"
            );
        }
        if let Some(p) = result
            .consensus_param_updates
            .as_ref()
            .and_then(|p| p.block.as_ref())
            && p.max_bytes > 0
        {
            let mut m = self.inner.max_block_bytes.write().unwrap();
            *m = self.inner.config.max_block_bytes.min(p.max_bytes as usize);
        }

        let failed = result.tx_results.iter().filter(|r| r.code != 0).count();
        let app_hash = result.app_hash.clone();
        let record = Arc::new(BlockRecord {
            height: block.height,
            hash: block.hash,
            parent_hash: prev.block_hash,
            time_ms: block.time_ms,
            proposer: block.proposer,
            txs: block.txs.clone(),
            result,
            app_hash: app_hash.clone(),
        });
        {
            let mut store = self.inner.store.lock().unwrap();
            for (i, tx) in block.txs.iter().enumerate() {
                store.txs.insert(tx_hash(tx), (block.height, i as u32));
            }
            store.blocks.insert(block.height, record);
            while store.blocks.len() > self.inner.config.retain_blocks {
                let (_, old) = store.blocks.pop_first().unwrap();
                for tx in &old.txs {
                    store.txs.remove(&tx_hash(tx));
                }
            }
        }
        self.inner.state.send_replace(ChainState {
            height: block.height,
            app_hash: app_hash.clone(),
            block_hash: block.hash,
            time_ms: block.time_ms,
        });
        info!(
            height = block.height,
            txs = block.txs.len(),
            failed,
            app_hash = hex::encode_upper(&app_hash),
            retain_height = commit.retain_height,
            "committed block"
        );

        self.update_mempool(&mut mempool, &block.txs).await;
        Ok(())
    }

    // ----------------------------------------------------------------------------------------
    // Mempool
    // ----------------------------------------------------------------------------------------

    /// Submit a transaction from a client: run `CheckTx` and, if it passes, add it to the
    /// mempool and publish it on [`Self::subscribe_gossip`] so the consensus layer can relay it.
    pub async fn submit_tx(&self, tx: Bytes) -> anyhow::Result<pb::ResponseCheckTx> {
        let res = self.add_tx(tx.clone()).await?;
        if res.code == 0 {
            let _ = self.inner.gossip.send(tx);
        }
        Ok(res)
    }

    /// Add a transaction relayed by a peer (not re-gossiped).
    pub async fn receive_tx(&self, tx: Bytes) -> anyhow::Result<pb::ResponseCheckTx> {
        self.add_tx(tx).await
    }

    /// Transactions accepted from local clients, to be relayed to peers. Mempool gossip is the
    /// consensus layer's job since it owns the p2p network.
    pub fn subscribe_gossip(&self) -> broadcast::Receiver<Bytes> {
        self.inner.gossip.subscribe()
    }

    async fn add_tx(&self, tx: Bytes) -> anyhow::Result<pb::ResponseCheckTx> {
        if tx.len() > self.max_tx_bytes() {
            bail!("tx too large ({} > {})", tx.len(), self.max_tx_bytes());
        }
        let hash = tx_hash(&tx);
        let mut mempool = self.inner.mempool.lock().await;
        if mempool.index.contains(&hash) {
            bail!("tx already exists in cache");
        }
        if self.inner.store.lock().unwrap().txs.contains_key(&hash) {
            bail!("tx already committed");
        }
        if mempool.queue.len() >= self.inner.config.mempool_size {
            bail!("mempool is full");
        }
        let res = self
            .inner
            .mempool_conn
            .check_tx(pb::RequestCheckTx {
                tx: tx.clone(),
                r#type: pb::CheckTxType::New as i32,
            })
            .await?;
        if res.code == 0 {
            mempool.index.insert(hash);
            mempool.queue.push_back((hash, tx));
        }
        Ok(res)
    }

    pub async fn mempool_size(&self) -> (usize, usize) {
        let m = self.inner.mempool.lock().await;
        (m.queue.len(), m.queue.iter().map(|(_, t)| t.len()).sum())
    }

    pub async fn mempool_txs(&self, limit: usize) -> Vec<Bytes> {
        let m = self.inner.mempool.lock().await;
        m.queue.iter().take(limit).map(|(_, t)| t.clone()).collect()
    }

    async fn reap(
        &self,
        max_bytes: usize,
        max_txs: usize,
        exclude: &HashSet<TxHash>,
    ) -> Vec<Bytes> {
        let m = self.inner.mempool.lock().await;
        let mut out = Vec::new();
        let mut size = 0;
        for (hash, tx) in m.queue.iter() {
            if out.len() >= max_txs {
                break;
            }
            if exclude.contains(hash) {
                continue;
            }
            if size + tx.len() > max_bytes {
                break;
            }
            size += tx.len();
            out.push(tx.clone());
        }
        out
    }

    /// Remove committed transactions and re-check the remaining ones against the new state.
    async fn update_mempool(&self, m: &mut Mempool, committed: &[Bytes]) {
        let committed: HashSet<TxHash> = committed.iter().map(|t| tx_hash(t)).collect();
        m.queue.retain(|(h, _)| !committed.contains(h));
        for h in &committed {
            m.index.remove(h);
        }
        if m.queue.is_empty() {
            return;
        }
        let pending: Vec<_> = m.queue.drain(..).collect();
        m.index.clear();
        for (hash, tx) in pending {
            let res = self
                .inner
                .mempool_conn
                .check_tx(pb::RequestCheckTx {
                    tx: tx.clone(),
                    r#type: pb::CheckTxType::Recheck as i32,
                })
                .await;
            match res {
                Ok(r) if r.code == 0 => {
                    m.index.insert(hash);
                    m.queue.push_back((hash, tx));
                }
                Ok(r) => debug!(
                    hash = hex::encode_upper(hash),
                    log = r.log,
                    "evicted tx on recheck"
                ),
                Err(err) => warn!(?err, "recheck failed"),
            }
        }
    }

    // ----------------------------------------------------------------------------------------
    // Queries
    // ----------------------------------------------------------------------------------------

    pub async fn query(
        &self,
        path: String,
        data: Bytes,
        height: i64,
        prove: bool,
    ) -> anyhow::Result<pb::ResponseQuery> {
        self.inner
            .query_conn
            .query(pb::RequestQuery {
                data,
                path,
                height,
                prove,
            })
            .await
    }

    pub async fn info(&self) -> anyhow::Result<pb::ResponseInfo> {
        self.inner
            .query_conn
            .info(pb::RequestInfo {
                version: "0.38.17".into(),
                block_version: 11,
                p2p_version: 8,
                abci_version: "2.0.0".into(),
            })
            .await
    }

    pub fn block(&self, height: i64) -> Option<Arc<BlockRecord>> {
        self.inner
            .store
            .lock()
            .unwrap()
            .blocks
            .get(&height)
            .cloned()
    }

    pub fn latest_block(&self) -> Option<Arc<BlockRecord>> {
        self.inner
            .store
            .lock()
            .unwrap()
            .blocks
            .last_key_value()
            .map(|(_, b)| b.clone())
    }

    pub fn earliest_height(&self) -> Option<i64> {
        self.inner
            .store
            .lock()
            .unwrap()
            .blocks
            .first_key_value()
            .map(|(h, _)| *h)
    }

    /// Look up a committed transaction: (block, index in block).
    pub fn tx(&self, hash: &TxHash) -> Option<(Arc<BlockRecord>, u32)> {
        let store = self.inner.store.lock().unwrap();
        let (height, index) = store.txs.get(hash)?;
        Some((store.blocks.get(height)?.clone(), *index))
    }

    /// Wait until a transaction is committed (or `timeout`).
    pub async fn wait_for_tx(
        &self,
        hash: &TxHash,
        timeout: Duration,
    ) -> Option<(Arc<BlockRecord>, u32)> {
        let mut rx = self.subscribe();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(found) = self.tx(hash) {
                return Some(found);
            }
            match tokio::time::timeout_at(deadline, rx.changed()).await {
                Ok(Ok(())) => continue,
                _ => return self.tx(hash),
            }
        }
    }

    pub fn now_ms() -> u64 {
        (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as u64
    }

    /// Genesis time in unix milliseconds.
    pub fn genesis_time_ms(&self) -> u64 {
        (self.genesis().genesis_time.unix_timestamp_nanos() / 1_000_000) as u64
    }
}

fn validator_from_update(u: &pb::ValidatorUpdate) -> anyhow::Result<Validator> {
    match u.pub_key.as_ref().and_then(|k| k.sum.as_ref()) {
        Some(crypto::public_key::Sum::Ed25519(pk)) => {
            let pk: [u8; 32] = pk[..].try_into().context("ed25519 key must be 32 bytes")?;
            Ok(Validator {
                public_key: pk,
                power: u.power,
                address: address(&pk),
            })
        }
        _ => bail!("only ed25519 validators are supported"),
    }
}
