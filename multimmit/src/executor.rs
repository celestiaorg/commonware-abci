//! Execution: turns marshal's finalized, totally ordered stream of producer blocks into ABCI
//! blocks.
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
//! - txs: the batch's transactions in output order
//! - hash: commitment to the previous hash, the closing record and the batch's block digests
//! - proposer: the producer that contributed most transactions
//!
//! Acknowledgements are held until the ABCI block is committed. Before executing, the output
//! index the block ends at is recorded; after a crash, redelivered updates up to that index are
//! skipped, and a block that was recorded but not committed is rebuilt from the redelivery.

use crate::body::Block;
use commonware_abci::{CommitVote, Driver, FinalizedBlock};
use commonware_actor::Feedback;
use commonware_consensus::{Reporter, multimmit::marshal::Update};
use commonware_cryptography::{Hasher as _, Sha256};
use commonware_utils::{Acknowledgement as _, acknowledgement::Exact};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

/// Seal regardless of time once a batch holds this many producer blocks.
const MAX_BATCH_BLOCKS: usize = 1024;

fn sealed_key(height: i64) -> String {
    format!("multimmit/sealed/{height}")
}

/// Output index the ABCI block at `height` ends at (0 before any block).
pub fn sealed_through(driver: &Driver, height: i64) -> u64 {
    driver
        .get_meta(&sealed_key(height))
        .and_then(|b| b.try_into().ok().map(u64::from_be_bytes))
        .unwrap_or(0)
}

/// Marshal's application reporter: forwards updates to the executor task.
#[derive(Clone)]
pub struct Executor {
    tx: mpsc::UnboundedSender<Update<Block>>,
}

impl Reporter for Executor {
    type Activity = Update<Block>;

    fn report(&mut self, activity: Self::Activity) -> Feedback {
        match self.tx.send(activity) {
            Ok(()) => Feedback::Ok,
            Err(_) => Feedback::Closed,
        }
    }
}

pub struct Config {
    pub driver: Driver,
    pub block_time: Duration,
    /// Consensus key of each chain's producer (indexed by chain).
    pub producers: Vec<[u8; 32]>,
}

struct Pending {
    blocks: Vec<Arc<Block>>,
    acks: Vec<Exact>,
    through: u64,
}

pub fn start(cfg: Config) -> Executor {
    let (tx, mut rx) = mpsc::unbounded_channel::<Update<Block>>();
    tokio::spawn(async move {
        let driver = cfg.driver;
        let mut executed = sealed_through(&driver, driver.state().height);
        info!(
            through = executed,
            height = driver.state().height,
            "executor resumed"
        );
        let mut pending = Pending {
            blocks: Vec::new(),
            acks: Vec::new(),
            through: executed,
        };
        while let Some(update) = rx.recv().await {
            match update {
                Update::Block {
                    index,
                    block,
                    acknowledgement,
                } => {
                    let index = index.get();
                    if index <= executed {
                        acknowledgement.acknowledge();
                        continue;
                    }
                    pending.blocks.push(block);
                    pending.acks.push(acknowledgement);
                    pending.through = index;
                }
                Update::Boundary {
                    through,
                    record,
                    acknowledgement,
                } => {
                    if pending.blocks.is_empty() {
                        // Nothing to seal (or already executed before a restart).
                        acknowledgement.acknowledge();
                        continue;
                    }
                    debug_assert!(through.get() >= pending.through);
                    pending.acks.push(acknowledgement);
                    let state = driver.state();
                    let newest = pending
                        .blocks
                        .iter()
                        .map(|b| b.body().timestamp_ms)
                        .max()
                        .unwrap_or(0);
                    let tx_bytes: usize = pending.blocks.iter().map(|b| b.body().tx_bytes()).sum();
                    let due = newest >= state.time_ms + cfg.block_time.as_millis() as u64
                        || pending.blocks.len() >= MAX_BATCH_BLOCKS
                        || tx_bytes >= driver.max_block_bytes();
                    if !due {
                        continue;
                    }
                    let height = state.height + 1;
                    let time_ms = newest.max(state.time_ms + 1);
                    let mut parts: Vec<Vec<u8>> = vec![
                        b"_COMMONWARE_ABCI_MULTIMMIT_BLOCK".to_vec(),
                        state.block_hash.to_vec(),
                        record.as_ref().to_vec(),
                    ];
                    let mut per_chain = vec![0usize; cfg.producers.len()];
                    let mut txs = Vec::new();
                    for b in &pending.blocks {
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
                    let proposer = cfg.producers.get(top).copied().unwrap_or_default();
                    let last_commit = driver
                        .validators()
                        .iter()
                        .map(|v| CommitVote {
                            public_key: v.public_key,
                            power: v.power,
                            signed: true,
                        })
                        .collect();
                    if let Err(err) =
                        driver.put_meta(&sealed_key(height), &pending.through.to_be_bytes())
                    {
                        error!(?err, "failed to record sealed batch; halting");
                        std::process::exit(2);
                    }
                    let n_blocks = pending.blocks.len();
                    let n_txs = txs.len();
                    let block = FinalizedBlock {
                        height,
                        time_ms,
                        hash,
                        proposer,
                        txs,
                        last_commit,
                        misbehavior: Vec::new(),
                    };
                    if let Err(err) = driver.finalize(block).await {
                        error!(?err, height, "execution failed; halting");
                        std::process::exit(2);
                    }
                    debug!(height, blocks = n_blocks, txs = n_txs, "sealed batch");
                    executed = pending.through;
                    for ack in pending.acks.drain(..) {
                        ack.acknowledge();
                    }
                    pending.blocks.clear();
                }
            }
        }
    });
    Executor { tx }
}
