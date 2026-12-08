//! Execution: turns each epoch's finalized, totally ordered stream of producer blocks into ABCI
//! blocks, and moves the chain from one epoch to the next.
//!
//! Marshal reports `Block` updates (one per finalized producer block, in output order) and
//! `Boundary` updates (each finalized leader closes a tip-history record), at the same places on
//! every node. Blocks accumulate into a batch; at a boundary the batch is *sealed* into one ABCI
//! block when its newest producer timestamp is at least one block time past the previous ABCI
//! block (or the batch is large). The rule only reads the stream, so every node seals the same
//! batches:
//!
//! - height: previous height + 1
//! - time: `max(previous time + 1ms, newest producer timestamp)` (producers' clocks are bounded
//!   by honest DA voters, see [`crate::app::MAX_CLOCK_DRIFT_MS`])
//! - txs: the batch's transactions in output order; registry txs are applied in the same order
//! - hash: commitment to the previous hash, the epoch, the closing record and the block digests
//! - proposer: the producer that contributed most transactions
//!
//! # Epochs
//!
//! Epoch `e` ends with the ABCI block at height [`Epochs::last`]. Once it is committed, the next
//! epoch's configuration is the state it produced (validator set + registry), so every change made
//! in epoch `e` takes effect in epoch `e + 1`. Anything epoch `e`'s instance finalizes afterwards
//! is acknowledged and dropped (its transactions are still in the mempool and get produced again).
//!
//! # Crash recovery
//!
//! Acknowledgements are held until the ABCI block is committed. Before executing, the (epoch,
//! output index) the block ends at is recorded; after a restart, redelivered updates up to that
//! index are skipped, and a block that was recorded but not committed is rebuilt from the
//! redelivery.

use crate::{
    body::Block,
    config::EpochConfig,
    shared::{Epochs, Shared},
};
use commonware_abci::{CommitVote, Driver, FinalizedBlock, ProposalContext};
use commonware_actor::Feedback;
use commonware_consensus::{Reporter, multimmit::marshal::Update};
use commonware_cryptography::{Hasher as _, Sha256};
use commonware_utils::{Acknowledgement as _, acknowledgement::Exact};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

/// Seal regardless of time once a batch holds this many producer blocks.
const MAX_BATCH_BLOCKS: usize = 1024;

fn sealed_key(height: i64) -> String {
    format!("multimmit/sealed/{height}")
}

/// (epoch, output index) the ABCI block at `height` ends at.
pub fn sealed(driver: &Driver, height: i64) -> Option<(u64, u64)> {
    let b = driver.get_meta(&sealed_key(height))?;
    Some((
        u64::from_be_bytes(b.get(..8)?.try_into().ok()?),
        u64::from_be_bytes(b.get(8..16)?.try_into().ok()?),
    ))
}

fn halt(what: &str, err: impl std::fmt::Debug) -> ! {
    error!(?err, "{what}; halting");
    std::process::exit(2)
}

/// Make sure the configuration of the epoch of the next block is stored (recomputes it after a
/// crash between committing an epoch's last block and storing the next configuration).
pub fn ensure_current_config(shared: &Shared) -> anyhow::Result<u64> {
    let state = shared.driver.state();
    let current = shared.epochs.epoch_of(state.height + 1);
    if shared.config(current).is_none() {
        anyhow::ensure!(
            current > 0 && state.height == shared.epochs.last(current - 1),
            "configuration of epoch {current} unknown"
        );
        let registry = shared.registry.lock().unwrap().registry.clone();
        let next = EpochConfig::new(&shared.driver.validators_at(state.height)?, registry);
        shared.store_config(current, &next)?;
    }
    shared.current.store(current, Ordering::SeqCst);
    Ok(current)
}

/// One epoch's marshal reporter: forwards updates (tagged with the epoch) to the executor task.
#[derive(Clone)]
pub struct Executor {
    epoch: u64,
    tx: mpsc::UnboundedSender<(u64, Update<Block>)>,
}

impl Reporter for Executor {
    type Activity = Update<Block>;

    fn report(&mut self, activity: Self::Activity) -> Feedback {
        match self.tx.send((self.epoch, activity)) {
            Ok(()) => Feedback::Ok,
            Err(_) => Feedback::Closed,
        }
    }
}

#[derive(Clone)]
pub struct Handle {
    tx: mpsc::UnboundedSender<(u64, Update<Block>)>,
}

impl Handle {
    pub fn reporter(&self, epoch: u64) -> Executor {
        Executor {
            epoch,
            tx: self.tx.clone(),
        }
    }
}

fn ack(update: Update<Block>) {
    match update {
        Update::Block {
            acknowledgement, ..
        }
        | Update::Boundary {
            acknowledgement, ..
        } => acknowledgement.acknowledge(),
    }
}

/// Start the executor. `entered` receives every epoch the chain enters.
pub fn start(shared: Shared, block_time: Duration, entered: mpsc::UnboundedSender<u64>) -> Handle {
    let (tx, mut rx) = mpsc::unbounded_channel::<(u64, Update<Block>)>();
    tokio::spawn(async move {
        let driver = shared.driver.clone();
        let epochs: Epochs = shared.epochs.clone();
        let mut current = shared.current_epoch();
        let mut executed = match sealed(&driver, driver.state().height) {
            Some((e, through)) if e == current => through,
            _ => 0,
        };
        info!(
            epoch = current,
            through = executed,
            height = driver.state().height,
            "executor resumed"
        );
        let mut producers = producer_keys(&shared, current);
        let mut blocks: Vec<Arc<Block>> = Vec::new();
        let mut acks: Vec<Exact> = Vec::new();
        let mut through = executed;
        while let Some((epoch, update)) = rx.recv().await {
            if epoch != current {
                ack(update);
                continue;
            }
            let record = match update {
                Update::Block {
                    index,
                    block,
                    acknowledgement,
                } => {
                    let index = index.get();
                    if index <= executed {
                        acknowledgement.acknowledge();
                    } else {
                        if let Err(err) = crate::light::record_block(&shared, &block) {
                            halt("failed to record producer block", err);
                        }
                        blocks.push(block);
                        acks.push(acknowledgement);
                        through = index;
                    }
                    continue;
                }
                Update::Boundary {
                    record,
                    acknowledgement,
                    ..
                } => {
                    if blocks.is_empty() {
                        acknowledgement.acknowledge();
                        continue;
                    }
                    acks.push(acknowledgement);
                    record
                }
            };
            let state = driver.state();
            let newest = blocks
                .iter()
                .map(|b| b.body().timestamp_ms)
                .max()
                .unwrap_or(0);
            let tx_bytes: usize = blocks.iter().map(|b| b.body().tx_bytes()).sum();
            let due = newest >= state.time_ms + block_time.as_millis() as u64
                || blocks.len() >= MAX_BATCH_BLOCKS
                || tx_bytes >= driver.max_block_bytes();
            if !due {
                continue;
            }
            let height = state.height + 1;
            let time_ms = newest.max(state.time_ms + 1);
            let mut parts: Vec<Vec<u8>> = vec![
                b"_COMMONWARE_ABCI_MULTIMMIT_BLOCK".to_vec(),
                state.block_hash.to_vec(),
                epoch.to_be_bytes().to_vec(),
                record.as_ref().to_vec(),
            ];
            let mut per_chain = vec![0usize; producers.len()];
            let mut txs = Vec::new();
            for b in &blocks {
                parts.push(b.reference().digest().as_ref().to_vec());
                let chain = b.header().chain().get() as usize;
                if let Some(c) = per_chain.get_mut(chain) {
                    *c += b.body().txs.len() + 1;
                }
                txs.extend(b.body().txs.iter().cloned());
            }
            let refs: Vec<&[u8]> = parts.iter().map(|p| p.as_slice()).collect();
            let hash: [u8; 32] = Sha256::hash(&refs).as_ref().try_into().unwrap();
            let top = (0..per_chain.len())
                .max_by_key(|i| (per_chain[*i], std::cmp::Reverse(*i)))
                .unwrap_or(0);
            let proposer = producers.get(top).copied().unwrap_or_default();
            let last_commit = driver
                .validators()
                .iter()
                .map(|v| CommitVote {
                    public_key: v.public_key,
                    power: v.power,
                    signed: true,
                })
                .collect();

            if let Err(err) = apply_registry(&shared, epoch, height, &blocks) {
                halt("failed to apply registry transactions", err);
            }
            let mut mark = epoch.to_be_bytes().to_vec();
            mark.extend_from_slice(&through.to_be_bytes());
            if let Err(err) = driver.put_meta(&sealed_key(height), &mark) {
                halt("failed to record sealed batch", err);
            }
            let n_blocks = blocks.len();
            // Every node runs PrepareProposal on the sealed batch itself (there is no single
            // proposer): data-square apps (celestia-app) build the block's square here, and every
            // node gets the same square and data root.
            let ctx = ProposalContext {
                height,
                time_ms,
                proposer,
                parent_hash: state.block_hash,
                hash: Some(hash),
            };
            let prepared = match driver.prepare_sealed(&ctx, txs).await {
                Ok(p) => p,
                Err(err) => halt("PrepareProposal on a sealed batch failed", err),
            };
            let n_txs = prepared.txs.len();
            let block = FinalizedBlock {
                height,
                time_ms,
                hash,
                proposer,
                txs: prepared.txs,
                last_commit,
                misbehavior: Vec::new(),
                data: prepared.data,
            };
            if let Err(err) = driver.finalize(block).await {
                halt("execution failed", err);
            }
            debug!(
                height,
                epoch,
                blocks = n_blocks,
                txs = n_txs,
                "sealed batch"
            );
            executed = through;
            for a in acks.drain(..) {
                a.acknowledge();
            }
            blocks.clear();

            // Epoch boundary: the next configuration is the state we just produced.
            if height == epochs.last(epoch) {
                let registry = shared.registry.lock().unwrap().registry.clone();
                let next = match driver.validators_at(height) {
                    Ok(v) => EpochConfig::new(&v, registry),
                    Err(err) => halt("no validator set at epoch end", err),
                };
                if let Err(err) = shared.store_config(epoch + 1, &next) {
                    halt("failed to store next epoch config", err);
                }
                current = epoch + 1;
                shared.current.store(current, Ordering::SeqCst);
                producers = producer_keys(&shared, current);
                executed = 0;
                through = 0;
                info!(
                    epoch = current,
                    height,
                    validators = next.validators.len(),
                    "entering epoch"
                );
                let _ = entered.send(current);
            }
        }
    });
    Handle { tx }
}

/// Consensus key of each chain's producer in `epoch` (chain `i` = participant `i`).
fn producer_keys(shared: &Shared, epoch: u64) -> Vec<[u8; 32]> {
    shared
        .config(epoch)
        .and_then(|c| c.members().ok())
        .map(|m| m.consensus)
        .unwrap_or_default()
}

fn apply_registry(
    shared: &Shared,
    epoch: u64,
    height: i64,
    blocks: &[Arc<Block>],
) -> anyhow::Result<()> {
    let mut state = shared.registry.lock().unwrap();
    if state.height >= height {
        return Ok(());
    }
    let validators = shared
        .config(epoch)
        .map(|c| c.validators)
        .unwrap_or_default();
    let is_validator = |k: &[u8; 32]| validators.iter().any(|(v, _)| v == k);
    let chain_id = shared.chain_id();
    for b in blocks {
        for tx in &b.body().registry {
            match state.registry.apply(&chain_id, tx, is_validator) {
                Ok(()) => info!(
                    height,
                    signer = hex::encode(tx.signer),
                    action = ?tx.action,
                    "registry updated"
                ),
                Err(reason) => debug!(height, reason, "registry tx skipped"),
            }
        }
    }
    state.height = height;
    state.persist(&shared.driver)?;
    shared.registry_pool.prune(&state.registry);
    Ok(())
}
