//! Consensus-agnostic ABCI driver.
//!
//! [`Driver`] owns the three ABCI connections CometBFT would normally open (consensus, mempool,
//! query), performs the startup handshake (`Info` / `InitChain`), runs a simple mempool backed by
//! `CheckTx`, and exposes the four hooks any consensus engine needs:
//!
//! - [`Driver::build_proposal`]: select transactions for a new block (`PrepareProposal`).
//! - [`Driver::finalize`]: execute a *finalized* block (`ProcessProposal`, then `FinalizeBlock` +
//!   `Commit`).
//! - [`Driver::query`] / [`Driver::submit_tx`]: serve clients (used by the RPC server).
//!
//! # Determinism
//!
//! `ProcessProposal` is evaluated at *execution* time, when the application is guaranteed to be
//! at the block's parent. Every honest node therefore reaches the same verdict; a rejected block
//! is executed with no transactions. Consensus engines are free to call
//! [`Driver::process_proposal`] before voting as an early filter, but must not rely on it being
//! reachable (the app may not have executed the parent yet in a pipelined protocol).
//!
//! The consensus engine is only responsible for ordering opaque blocks of transactions; it never
//! needs to understand the state machine.

pub use crate::store::BlockRecord;
use crate::{
    client::Client,
    genesis::{Genesis, address},
    proto::{abci as pb, crypto, types},
    store::Store,
};
use anyhow::{Context as _, bail};
use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{HashSet, VecDeque},
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Duration,
};
use tendermint_proto::google;
use time::OffsetDateTime;
use tokio::sync::{Mutex, broadcast, watch};
use tracing::{debug, info, warn};

/// SHA-256 transaction hash (CometBFT's tx hash).
pub type TxHash = [u8; 32];

/// CometBFT's tx hash. As in celestia-core, a celestia `BlobTx` hashes as its inner SDK
/// transaction (the blobs are committed to by the block's data root instead).
pub fn tx_hash(tx: &[u8]) -> TxHash {
    match crate::proto_wire::unwrap_blob_tx(tx) {
        Some(inner) => Sha256::digest(&inner).into(),
        None => Sha256::digest(tx).into(),
    }
}

/// Commitment to a block's data that the application computes in `PrepareProposal` and checks in
/// `ProcessProposal`: celestia-app's data square (celestia-core extension fields
/// `square_size` and `data_root_hash`). Consensus engines carry it in their blocks unchanged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataCommitment {
    pub square_size: u64,
    pub data_root: Bytes,
}

/// A block body built by [`Driver::build_proposal`].
#[derive(Clone, Debug, Default)]
pub struct Proposal {
    pub txs: Vec<Bytes>,
    /// Set by data-square applications (celestia-app); `None` for ordinary SDK apps.
    pub data: Option<DataCommitment>,
}

/// Driver configuration.
#[derive(Clone, Debug)]
pub struct Config {
    /// ABCI application address (`tcp://127.0.0.1:26658` or `unix:///path/to.sock`).
    pub abci_addr: String,
    /// Parsed genesis document.
    pub genesis: Genesis,
    /// Directory where the driver persists its block/tx index and validator sets.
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
    /// If the application has no state, skip `InitChain`: the caller restores a snapshot
    /// (state sync) and then calls [`Driver::complete_restore`].
    pub state_sync: bool,
}

/// A member of the application's validator set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Validator {
    pub public_key: [u8; 32],
    pub power: i64,
    pub address: [u8; 20],
}

impl Validator {
    pub fn new(public_key: [u8; 32], power: i64) -> Self {
        Self {
            public_key,
            power,
            address: address(&public_key),
        }
    }
}

/// One validator's participation in the commit of an earlier block (`decided_last_commit`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitVote {
    pub public_key: [u8; 32],
    pub power: i64,
    pub signed: bool,
}

/// Evidence of a validator misbehaving (passed to the app as ABCI `misbehavior`, e.g. so the
/// Cosmos SDK's x/evidence slashes and tombstones it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Misbehavior {
    /// Consensus public key of the offender.
    pub public_key: [u8; 32],
    /// Its voting power at the time of the infraction.
    pub power: i64,
    /// ABCI height of the infraction.
    pub height: i64,
    /// Time of the infraction (unix milliseconds).
    pub time_ms: u64,
    /// Total voting power of the validator set at the time of the infraction.
    pub total_power: i64,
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
    /// Signers of an earlier block, as recorded *in this block* by consensus (so that every node
    /// passes identical `decided_last_commit` votes). Empty if the block carries none.
    pub last_commit: Vec<CommitVote>,
    /// Misbehavior evidence committed by this block (duplicate votes).
    pub misbehavior: Vec<Misbehavior>,
    /// The proposal's data commitment (see [`Proposal::data`]).
    pub data: Option<DataCommitment>,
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
    snapshot_conn: Client,
    config: Config,
    /// Set while the app is empty and waiting for a snapshot restore (state sync).
    awaiting_restore: std::sync::atomic::AtomicBool,
    validators: RwLock<Vec<Validator>>,
    max_block_bytes: RwLock<usize>,
    /// The app is celestia-app: blocks carry a data square commitment, and `BlobTx` wrappers are
    /// stripped before `FinalizeBlock` (as celestia-core does).
    data_square: bool,
    /// Data commitment of an empty block, learned from the app (proposals made while the app is
    /// not yet at the parent are empty and use it).
    empty_data: std::sync::Mutex<Option<DataCommitment>>,
    state: watch::Sender<ChainState>,
    mempool: Mutex<Mempool>,
    store: Store,
    exec_lock: Mutex<()>,
    gossip: broadcast::Sender<Bytes>,
    committed: broadcast::Sender<Arc<BlockRecord>>,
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
        let snapshot_conn = Client::connect("snapshot", &config.abci_addr, t).await?;
        std::fs::create_dir_all(&config.data_dir)?;

        let info = consensus
            .info(pb::RequestInfo {
                version: "0.38.17".into(),
                block_version: 11,
                p2p_version: 8,
                abci_version: "2.0.0".into(),
            })
            .await?;
        let data_square = info.data == "celestia-app";
        info!(
            app = info.data,
            version = info.version,
            app_version = info.app_version,
            last_height = info.last_block_height,
            app_hash = hex::encode_upper(&info.last_block_app_hash),
            data_square,
            "ABCI handshake"
        );

        let genesis = &config.genesis;
        let store = Store::open(&config.data_dir.join("index.redb"))?;
        let mut max_block_bytes = config.max_block_bytes;
        if let Some(p) = genesis
            .consensus_params
            .as_ref()
            .and_then(|p| p.block.as_ref())
            && p.max_bytes > 0
        {
            max_block_bytes = max_block_bytes.min(p.max_bytes as usize);
        }

        let genesis_height = (genesis.initial_height - 1) as u64;
        let awaiting_restore = info.last_block_height == 0 && config.state_sync;
        let (state, validators) = if awaiting_restore {
            info!("application is empty: waiting for a state-sync snapshot (InitChain skipped)");
            let state = ChainState {
                height: genesis.initial_height - 1,
                app_hash: Bytes::new(),
                block_hash: [0; 32],
                time_ms: 0,
            };
            (state, Vec::new())
        } else if info.last_block_height == 0 {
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
            let validators = apply_updates(Vec::new(), &updates)?;
            if validators.is_empty() {
                bail!("InitChain produced an empty validator set");
            }
            store.put_validators(genesis_height, &validators)?;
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
            let height = info.last_block_height;
            let validators = store.validators_at(height as u64)?.with_context(|| {
                format!(
                    "application is at height {height} but the driver index has no validator \
                         set (was {} deleted?)",
                    config.data_dir.join("index.redb").display()
                )
            })?;
            let (block_hash, time_ms) = store
                .block(height)
                .map(|b| (b.hash[..].try_into().unwrap_or([0; 32]), b.time_ms))
                .unwrap_or(([0; 32], 0));
            let state = ChainState {
                height,
                app_hash: info.last_block_app_hash,
                block_hash,
                time_ms,
            };
            (state, validators)
        };

        let (state_tx, _) = watch::channel(state);
        Ok(Self {
            inner: Arc::new(Inner {
                consensus,
                mempool_conn,
                query_conn,
                snapshot_conn,
                awaiting_restore: std::sync::atomic::AtomicBool::new(awaiting_restore),
                validators: RwLock::new(validators),
                max_block_bytes: RwLock::new(max_block_bytes),
                data_square,
                empty_data: std::sync::Mutex::new(None),
                state: state_tx,
                mempool: Mutex::new(Mempool::default()),
                store,
                exec_lock: Mutex::new(()),
                gossip: broadcast::channel(4096).0,
                committed: broadcast::channel(256).0,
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

    /// The application's current validator set (after the last committed block).
    pub fn validators(&self) -> Vec<Validator> {
        self.inner.validators.read().unwrap().clone()
    }

    /// The validator set in effect after executing `height` (`initial_height - 1` = genesis set).
    ///
    /// Deterministic across nodes, so consensus engines can derive their participant sets from it
    /// (e.g. at epoch boundaries).
    pub fn validators_at(&self, height: i64) -> anyhow::Result<Vec<Validator>> {
        self.inner
            .store
            .validators_at(height.max(0) as u64)?
            .context("no validator set recorded at or below height")
    }

    /// App hash after executing `height`.
    pub fn app_hash_at(&self, height: i64) -> Option<Bytes> {
        self.inner.store.block(height).map(|b| b.app_hash)
    }

    /// Consensus hash of the block executed at `height`.
    pub fn block_hash_at(&self, height: i64) -> Option<[u8; 32]> {
        self.inner
            .store
            .block(height)
            .and_then(|b| b.hash[..].try_into().ok())
    }

    /// Committed blocks, as they are executed (used by websocket subscriptions).
    pub fn subscribe_blocks(&self) -> broadcast::Receiver<Arc<BlockRecord>> {
        self.inner.committed.subscribe()
    }

    pub(crate) fn store(&self) -> &Store {
        &self.inner.store
    }

    /// Consensus-engine metadata persisted next to the block index (e.g. epoch configurations).
    pub fn get_meta(&self, key: &str) -> Option<Vec<u8>> {
        self.inner.store.get_meta(key)
    }

    /// Persist consensus-engine metadata.
    pub fn put_meta(&self, key: &str, value: &[u8]) -> anyhow::Result<()> {
        self.inner.store.put_meta(key, value)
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

    fn misbehavior(evidence: &[Misbehavior]) -> Vec<pb::Misbehavior> {
        evidence
            .iter()
            .map(|m| pb::Misbehavior {
                r#type: pb::MisbehaviorType::DuplicateVote as i32,
                validator: Some(pb::Validator {
                    address: Bytes::copy_from_slice(&address(&m.public_key)),
                    power: m.power,
                }),
                height: m.height,
                time: Some(ms_to_timestamp(m.time_ms)),
                total_voting_power: m.total_power,
            })
            .collect()
    }

    fn commit_info(votes: &[CommitVote]) -> pb::CommitInfo {
        pb::CommitInfo {
            round: 0,
            votes: votes
                .iter()
                .map(|v| pb::VoteInfo {
                    validator: Some(pb::Validator {
                        address: Bytes::copy_from_slice(&address(&v.public_key)),
                        power: v.power,
                    }),
                    block_id_flag: if v.signed {
                        types::BlockIdFlag::Commit as i32
                    } else {
                        types::BlockIdFlag::Absent as i32
                    },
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
    ) -> Proposal {
        let max_bytes = self.max_block_bytes();
        let max_txs = self.max_block_txs();
        let txs = self.reap(max_bytes, max_txs, exclude).await;
        let Some(_guard) = self.lock_at_parent(ctx, wait).await else {
            debug!(
                height = ctx.height,
                "app not at parent, skipping PrepareProposal"
            );
            if self.inner.data_square {
                // Without PrepareProposal there is no data root for these txs: propose an empty
                // block (the txs stay in the mempool).
                let data = self.inner.empty_data.lock().unwrap().clone();
                return Proposal {
                    txs: Vec::new(),
                    data,
                };
            }
            return Proposal { txs, data: None };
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
            Ok((res, data)) => {
                if data.is_some() {
                    // The data commitment covers exactly the returned txs: never trim them.
                    if res.txs.is_empty() {
                        *self.inner.empty_data.lock().unwrap() = data.clone();
                    }
                    return Proposal { txs: res.txs, data };
                }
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
                Proposal {
                    txs: out,
                    data: None,
                }
            }
            Err(err) => {
                warn!(?err, "PrepareProposal failed, proposing reaped txs");
                Proposal { txs, data: None }
            }
        }
    }

    /// `PrepareProposal` on a given transaction list, for engines whose blocks every node assembles
    /// deterministically instead of one proposer building them (Multimmit's sealed batches).
    ///
    /// Data-square apps (celestia-app) build the block's data square here and may drop
    /// transactions (invalid ones, or ones that don't fit the square): every node gets the same
    /// result because celestia-app's `PrepareProposal` is a deterministic function of the state and
    /// the input (its `ProcessProposal` re-derives the square on every node). Dropped transactions
    /// stay in the mempool. Other apps get `txs` back unchanged, without a call.
    pub async fn prepare_sealed(
        &self,
        ctx: &ProposalContext,
        txs: Vec<Bytes>,
    ) -> anyhow::Result<Proposal> {
        if !self.inner.data_square {
            return Ok(Proposal { txs, data: None });
        }
        let _guard = self
            .lock_at_parent(ctx, Duration::from_secs(60))
            .await
            .with_context(|| format!("app not at the parent of height {}", ctx.height))?;
        let req = pb::RequestPrepareProposal {
            max_tx_bytes: self.max_block_bytes() as i64,
            txs,
            local_last_commit: Some(pb::ExtendedCommitInfo::default()),
            misbehavior: vec![],
            height: ctx.height,
            time: Some(ms_to_timestamp(ctx.time_ms)),
            next_validators_hash: self.validators_hash(),
            proposer_address: Bytes::copy_from_slice(&address(&ctx.proposer)),
        };
        let (res, data) = self.inner.consensus.prepare_proposal(req).await?;
        let data = data.context("data-square app returned no data commitment")?;
        Ok(Proposal {
            txs: res.txs,
            data: Some(data),
        })
    }

    /// Early (pre-vote) `ProcessProposal` check.
    ///
    /// Returns `Ok(None)` if the app is not at the block's parent after waiting up to `wait`.
    /// The authoritative verdict is the one taken in [`Self::finalize`].
    pub async fn process_proposal(
        &self,
        ctx: &ProposalContext,
        txs: &[Bytes],
        data: Option<&DataCommitment>,
        last_commit: &[CommitVote],
        wait: Duration,
    ) -> anyhow::Result<Option<bool>> {
        let Some(_guard) = self.lock_at_parent(ctx, wait).await else {
            return Ok(None);
        };
        self.process_proposal_locked(ctx, txs, data, last_commit, &[])
            .await
            .map(Some)
    }

    async fn process_proposal_locked(
        &self,
        ctx: &ProposalContext,
        txs: &[Bytes],
        data: Option<&DataCommitment>,
        last_commit: &[CommitVote],
        misbehavior: &[Misbehavior],
    ) -> anyhow::Result<bool> {
        let req = pb::RequestProcessProposal {
            txs: txs.to_vec(),
            // Must be identical to what `finalize` sends: the SDK's optimistic execution runs
            // the block with the ProcessProposal request and reuses the result in FinalizeBlock.
            proposed_last_commit: Some(Self::commit_info(last_commit)),
            misbehavior: Self::misbehavior(misbehavior),
            hash: Bytes::copy_from_slice(&ctx.hash.unwrap_or_default()),
            height: ctx.height,
            time: Some(ms_to_timestamp(ctx.time_ms)),
            next_validators_hash: self.validators_hash(),
            proposer_address: Bytes::copy_from_slice(&address(&ctx.proposer)),
        };
        let res = self.inner.consensus.process_proposal(req, data).await?;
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
        anyhow::ensure!(
            !self.awaiting_restore(),
            "cannot execute blocks before the state-sync snapshot is restored"
        );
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

        // Authoritative ProcessProposal: the app is exactly at the parent now, so every honest
        // node reaches the same verdict. Rejected blocks are executed empty.
        let ctx = ProposalContext {
            height: block.height,
            time_ms: block.time_ms,
            proposer: block.proposer,
            parent_hash: prev.block_hash,
            hash: Some(block.hash),
        };
        let accepted = self
            .process_proposal_locked(
                &ctx,
                &block.txs,
                block.data.as_ref(),
                &block.last_commit,
                &block.misbehavior,
            )
            .await
            .with_context(|| format!("ProcessProposal at height {}", block.height))?;
        let txs = if accepted && self.inner.data_square {
            // celestia-core executes the SDK transactions only: blobs are committed to by the
            // data root, not executed.
            block
                .txs
                .iter()
                .map(|t| crate::proto_wire::unwrap_blob_tx(t).unwrap_or_else(|| t.clone()))
                .collect()
        } else if accepted {
            block.txs.clone()
        } else {
            warn!(
                height = block.height,
                txs = block.txs.len(),
                "app rejected finalized block in ProcessProposal; executing it empty"
            );
            Vec::new()
        };

        let last_commit = Self::commit_info(&block.last_commit);
        let req = pb::RequestFinalizeBlock {
            txs: txs.clone(),
            decided_last_commit: Some(last_commit.clone()),
            misbehavior: Self::misbehavior(&block.misbehavior),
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
        if result.tx_results.len() != txs.len() {
            warn!(
                height = block.height,
                txs = txs.len(),
                results = result.tx_results.len(),
                "tx result count mismatch"
            );
        }

        // Validator set changes take effect in the driver immediately; consensus engines decide
        // when to adopt them (see `validators_at`).
        let new_validators = if result.validator_updates.is_empty() {
            None
        } else {
            let current = self.validators();
            let updated = apply_updates(current, &result.validator_updates)?;
            info!(
                height = block.height,
                updates = result.validator_updates.len(),
                validators = updated.len(),
                "validator set updated"
            );
            Some(updated)
        };
        if let Some(p) = result
            .consensus_param_updates
            .as_ref()
            .and_then(|p| p.block.as_ref())
            && p.max_bytes > 0
        {
            let mut m = self.inner.max_block_bytes.write().unwrap();
            *m = self.inner.config.max_block_bytes.min(p.max_bytes as usize);
        }

        for m in &block.misbehavior {
            warn!(
                height = block.height,
                validator = hex::encode_upper(address(&m.public_key)),
                infraction_height = m.height,
                "submitted duplicate-vote evidence to the application"
            );
        }
        let failed = result.tx_results.iter().filter(|r| r.code != 0).count();
        let app_hash = result.app_hash.clone();
        let record = BlockRecord {
            height: block.height,
            hash: Bytes::copy_from_slice(&block.hash),
            parent_hash: Bytes::copy_from_slice(&prev.block_hash),
            time_ms: block.time_ms,
            proposer: Bytes::copy_from_slice(&block.proposer),
            // The block's transactions as proposed, BlobTx wrappers (and so blob data) included,
            // like celestia-core's block store: the data square must be rebuildable from them.
            txs: if accepted {
                block.txs.clone()
            } else {
                Vec::new()
            },
            result: Some(result),
            app_hash: app_hash.clone(),
            rejected: !accepted,
            last_commit: Some(last_commit),
            square_size: block.data.as_ref().map_or(0, |d| d.square_size),
            data_root: block
                .data
                .as_ref()
                .map(|d| d.data_root.clone())
                .unwrap_or_default(),
        };
        // Index (and validator set) are written *before* Commit: if we crash in between, the app
        // re-executes this height on restart and the record is rewritten identically.
        self.inner
            .store
            .put_block(&record, new_validators.as_deref())
            .context("writing block index")?;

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
        if let Some(vals) = new_validators {
            *self.inner.validators.write().unwrap() = vals;
        }
        self.inner.state.send_replace(ChainState {
            height: block.height,
            app_hash: app_hash.clone(),
            block_hash: block.hash,
            time_ms: block.time_ms,
        });
        info!(
            height = block.height,
            txs = txs.len(),
            failed,
            app_hash = hex::encode_upper(&app_hash),
            retain_height = commit.retain_height,
            "committed block"
        );
        let _ = self.inner.committed.send(Arc::new(record));

        // Drop every tx of the finalized block from the mempool, even if the block was rejected.
        self.update_mempool(&mut mempool, &block.txs).await;
        Ok(())
    }

    // ----------------------------------------------------------------------------------------
    // State sync (ABCI snapshots)
    // ----------------------------------------------------------------------------------------

    /// Whether the app is empty and waiting for [`Self::complete_restore`].
    pub fn awaiting_restore(&self) -> bool {
        self.inner
            .awaiting_restore
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Snapshots the application can serve to peers.
    pub async fn list_snapshots(&self) -> anyhow::Result<Vec<pb::Snapshot>> {
        Ok(self.inner.snapshot_conn.list_snapshots().await?.snapshots)
    }

    /// One chunk of a local snapshot (served to peers).
    pub async fn load_snapshot_chunk(
        &self,
        height: u64,
        format: u32,
        chunk: u32,
    ) -> anyhow::Result<Bytes> {
        Ok(self
            .inner
            .snapshot_conn
            .load_snapshot_chunk(pb::RequestLoadSnapshotChunk {
                height,
                format,
                chunk,
            })
            .await?
            .chunk)
    }

    /// Offer a snapshot to the (empty) application. Returns the ABCI `OfferSnapshot` result
    /// (`1` = ACCEPT).
    pub async fn offer_snapshot(
        &self,
        snapshot: pb::Snapshot,
        app_hash: Bytes,
    ) -> anyhow::Result<i32> {
        anyhow::ensure!(self.awaiting_restore(), "application already has state");
        Ok(self
            .inner
            .snapshot_conn
            .offer_snapshot(pb::RequestOfferSnapshot {
                snapshot: Some(snapshot),
                app_hash,
            })
            .await?
            .result)
    }

    /// Apply one snapshot chunk.
    pub async fn apply_snapshot_chunk(
        &self,
        index: u32,
        chunk: Bytes,
        sender: String,
    ) -> anyhow::Result<pb::ResponseApplySnapshotChunk> {
        self.inner
            .snapshot_conn
            .apply_snapshot_chunk(pb::RequestApplySnapshotChunk {
                index,
                chunk,
                sender,
            })
            .await
    }

    /// Finish a state-sync restore: check that the app reports `height`, and initialize the
    /// driver's view of the chain at that block (validator set as committed by consensus).
    /// Returns the restored app hash.
    pub async fn complete_restore(
        &self,
        height: i64,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
        time_ms: u64,
        proposer: [u8; 32],
        validators: Vec<Validator>,
    ) -> anyhow::Result<Bytes> {
        let _guard = self.inner.exec_lock.lock().await;
        let info = self.info().await?;
        anyhow::ensure!(
            info.last_block_height == height,
            "restored app is at height {} (expected {height})",
            info.last_block_height
        );
        let mut validators = validators;
        validators.sort_by_key(|v| v.public_key);
        let record = BlockRecord {
            height,
            hash: Bytes::copy_from_slice(&block_hash),
            parent_hash: Bytes::copy_from_slice(&parent_hash),
            time_ms,
            proposer: Bytes::copy_from_slice(&proposer),
            txs: Vec::new(),
            result: None,
            app_hash: info.last_block_app_hash.clone(),
            rejected: false,
            last_commit: None,
            square_size: 0,
            data_root: Bytes::new(),
        };
        self.inner
            .store
            .put_block(&record, Some(&validators))
            .context("writing restored block")?;
        *self.inner.validators.write().unwrap() = validators;
        self.inner.state.send_replace(ChainState {
            height,
            app_hash: info.last_block_app_hash.clone(),
            block_hash,
            time_ms,
        });
        self.inner
            .awaiting_restore
            .store(false, std::sync::atomic::Ordering::SeqCst);
        info!(
            height,
            app_hash = hex::encode_upper(&info.last_block_app_hash),
            "state sync: snapshot restored"
        );
        Ok(info.last_block_app_hash)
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
        if self.inner.store.has_tx(&hash) {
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

    pub fn block(&self, height: i64) -> Option<BlockRecord> {
        self.inner.store.block(height)
    }

    pub fn latest_block(&self) -> Option<BlockRecord> {
        self.inner
            .store
            .latest_height()
            .and_then(|h| self.inner.store.block(h))
    }

    pub fn earliest_height(&self) -> Option<i64> {
        self.inner.store.earliest_height()
    }

    /// Look up a committed transaction: (block, index in block).
    pub fn tx(&self, hash: &TxHash) -> Option<(BlockRecord, u32)> {
        self.inner.store.tx(hash)
    }

    /// Wait until a transaction is committed (or `timeout`).
    pub async fn wait_for_tx(
        &self,
        hash: &TxHash,
        timeout: Duration,
    ) -> Option<(BlockRecord, u32)> {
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

/// Apply ABCI validator updates (absolute powers; power 0 removes) to a validator set.
fn apply_updates(
    mut set: Vec<Validator>,
    updates: &[pb::ValidatorUpdate],
) -> anyhow::Result<Vec<Validator>> {
    for u in updates {
        let pk: [u8; 32] = match u.pub_key.as_ref().and_then(|k| k.sum.as_ref()) {
            Some(crypto::public_key::Sum::Ed25519(pk)) => {
                pk[..].try_into().context("ed25519 key must be 32 bytes")?
            }
            _ => bail!("only ed25519 validators are supported"),
        };
        set.retain(|v| v.public_key != pk);
        if u.power > 0 {
            set.push(Validator::new(pk, u.power));
        }
    }
    set.sort_by_key(|v| v.public_key);
    Ok(set)
}
