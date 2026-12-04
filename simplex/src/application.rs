//! Glue between simplex/marshal and the generic ABCI [`Driver`].
//!
//! - [`App`] implements [`commonware_consensus::Application`]: it builds blocks from the ABCI
//!   mempool (`PrepareProposal`) and verifies proposals (`ProcessProposal`). It is wrapped by
//!   marshal's [`Inline`](commonware_consensus::marshal::standard::Inline) adapter, which turns it
//!   into the simplex `Automaton`/`Relay`/`Reporter` and handles block dissemination.
//! - [`Finalizer`] receives finalized blocks from marshal *in height order* and executes them
//!   through `FinalizeBlock` + `Commit`, acknowledging each one only after the app has committed.

use crate::block::{Block, MAX_BLOCK_BYTES, MAX_TX_BYTES, MAX_TXS};
use commonware_abci::{Driver, FinalizedBlock, ProposalContext, TxHash, tx_hash};
use commonware_actor::Feedback;
use commonware_consensus::{
    Heightable, Reporter,
    marshal::{Update, ancestry::Ancestry},
    simplex::types::Context,
};
use commonware_cryptography::{Digested, Digestible, ed25519, sha256};
use commonware_runtime::Clock;
use commonware_utils::{Acknowledgement as _, acknowledgement::Exact};
use futures::StreamExt as _;
use std::{collections::HashSet, time::Duration};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

pub type Scheme = commonware_consensus::simplex::scheme::ed25519::Scheme;

/// Maximum tolerated clock drift for proposal timestamps.
const MAX_DRIFT_MS: u64 = 5_000;

/// How many not-yet-executed ancestors to scan when de-duplicating mempool transactions.
const MAX_PENDING_ANCESTORS: usize = 32;

fn key_bytes(pk: &ed25519::PublicKey) -> [u8; 32] {
    pk.as_ref()
        .try_into()
        .expect("ed25519 public key is 32 bytes")
}

fn digest_bytes(d: &sha256::Digest) -> [u8; 32] {
    d.as_ref().try_into().expect("sha256 digest is 32 bytes")
}

#[derive(Clone)]
pub struct App {
    driver: Driver,
    /// ABCI height of consensus height 0 (`initial_height - 1`).
    height_offset: i64,
    /// Target interval between blocks.
    block_time: Duration,
    /// Max time to wait for the parent to be executed before calling Prepare/ProcessProposal.
    parent_wait: Duration,
}

impl App {
    pub fn new(driver: Driver, block_time: Duration, parent_wait: Duration) -> Self {
        let height_offset = driver.genesis().initial_height - 1;
        Self {
            driver,
            height_offset,
            block_time,
            parent_wait,
        }
    }

    fn abci_height(&self, block: &Block) -> i64 {
        self.height_offset + block.height.get() as i64
    }
}

impl<E> commonware_consensus::Application<E> for App
where
    E: Clock + Send + Sync + 'static,
{
    type SigningScheme = Scheme;
    type Context = Context<sha256::Digest, ed25519::PublicKey>;
    type Block = Block;
    type Input = ();

    async fn propose(
        &mut self,
        (runtime, context): (E, Self::Context),
        mut ancestry: impl Ancestry<Self::Block>,
        _input: (),
    ) -> Option<Digested<Self::Block>> {
        let parent = ancestry.next().await?;
        let height = parent.height().next();
        let abci_height = self.height_offset + height.get() as i64;

        // Pace block production (like CometBFT's `timeout_commit`).
        let target = parent.inner().timestamp + self.block_time.as_millis() as u64;
        let now = Driver::now_ms();
        if target > now {
            runtime.sleep(Duration::from_millis(target - now)).await;
        }

        // Transactions already included in ancestors that the app has not executed yet must not
        // be proposed again (they are only removed from the mempool on commit).
        let mut exclude: HashSet<TxHash> = HashSet::new();
        let executed = self.driver.state().height;
        let mut cursor = Some(parent.clone());
        let mut scanned = 0;
        while let Some(b) = cursor {
            if self.abci_height(b.inner()) <= executed || scanned >= MAX_PENDING_ANCESTORS {
                break;
            }
            exclude.extend(b.inner().txs.iter().map(|t| tx_hash(t)));
            scanned += 1;
            cursor = ancestry.next().await;
        }

        let timestamp = Driver::now_ms().max(parent.inner().timestamp);
        let proposer = key_bytes(&context.leader);
        let ctx = ProposalContext {
            height: abci_height,
            time_ms: timestamp,
            proposer,
            parent_hash: digest_bytes(&parent.digest()),
            hash: None,
        };
        let txs = self
            .driver
            .build_proposal(&ctx, &exclude, self.parent_wait)
            .await;
        let block = Block::new(parent.digest(), height, timestamp, proposer, txs);
        let digest = block.digest();

        // Like CometBFT, run ProcessProposal on our own block too: it guards against proposing
        // something the app rejects and lets the SDK execute it optimistically.
        let ctx = ProposalContext {
            hash: Some(digest_bytes(&digest)),
            ..ctx
        };
        match self
            .driver
            .process_proposal(&ctx, &block.txs, Duration::ZERO)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                warn!(
                    height = abci_height,
                    "app rejected our own proposal; skipping view"
                );
                return None;
            }
            Err(err) => warn!(
                ?err,
                height = abci_height,
                "ProcessProposal on own block failed"
            ),
        }
        info!(
            height = abci_height,
            view = %context.round,
            txs = block.txs.len(),
            %digest,
            "proposed block"
        );
        Some(Digested::precomputed(block, digest))
    }

    async fn verify(
        &mut self,
        (runtime, context): (E, Self::Context),
        mut ancestry: impl Ancestry<Self::Block>,
    ) -> bool {
        let Some(block) = ancestry.next().await else {
            return futures::future::pending().await;
        };
        let Some(parent) = ancestry.next().await else {
            return futures::future::pending().await;
        };
        let b = block.inner();
        let abci_height = self.abci_height(b);

        // Consensus-level checks (deterministic).
        if b.proposer != key_bytes(&context.leader) {
            warn!(
                height = abci_height,
                "rejecting block: proposer is not the view leader"
            );
            return false;
        }
        if b.timestamp < parent.inner().timestamp {
            warn!(
                height = abci_height,
                "rejecting block: timestamp before parent"
            );
            return false;
        }
        if b.txs.len() > MAX_TXS
            || b.tx_bytes() > MAX_BLOCK_BYTES
            || b.txs.iter().any(|t| t.len() > MAX_TX_BYTES)
        {
            warn!(
                height = abci_height,
                "rejecting block: size limits exceeded"
            );
            return false;
        }

        // A timestamp from the future may become valid later: wait instead of rejecting.
        let now = Driver::now_ms();
        if b.timestamp > now + MAX_DRIFT_MS {
            runtime
                .sleep(Duration::from_millis(b.timestamp - now - MAX_DRIFT_MS))
                .await;
        }

        // Application-level checks.
        let ctx = ProposalContext {
            height: abci_height,
            time_ms: b.timestamp,
            proposer: b.proposer,
            parent_hash: digest_bytes(&parent.digest()),
            hash: Some(digest_bytes(&block.digest())),
        };
        match self
            .driver
            .process_proposal(&ctx, &b.txs, self.parent_wait)
            .await
        {
            Ok(valid) => {
                debug!(height = abci_height, valid, "verified block");
                valid
            }
            Err(err) => {
                // Not a verdict: abstain (consensus will time out the view if needed).
                error!(
                    ?err,
                    height = abci_height,
                    "ProcessProposal failed; abstaining"
                );
                futures::future::pending().await
            }
        }
    }
}

/// Receives finalized blocks from marshal (in order, at least once).
#[derive(Clone)]
pub struct Finalizer {
    sender: mpsc::UnboundedSender<(Digested<Block>, Exact)>,
}

impl Finalizer {
    /// Create the reporter and spawn the task that executes finalized blocks.
    pub fn start(driver: Driver) -> Self {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Digested<Block>, Exact)>();
        let offset = driver.genesis().initial_height - 1;
        tokio::spawn(async move {
            while let Some((block, ack)) = receiver.recv().await {
                let b = block.inner();
                if b.height.get() == 0 {
                    ack.acknowledge();
                    continue;
                }
                let finalized = FinalizedBlock {
                    height: offset + b.height.get() as i64,
                    time_ms: b.timestamp,
                    hash: digest_bytes(&block.digest()),
                    proposer: b.proposer,
                    txs: b.txs.clone(),
                };
                let mut attempts = 0;
                loop {
                    match driver.finalize(finalized.clone()).await {
                        Ok(()) => break,
                        Err(err) => {
                            attempts += 1;
                            error!(
                                ?err,
                                height = finalized.height,
                                attempts,
                                "failed to execute finalized block"
                            );
                            if attempts >= 5 {
                                error!("ABCI application unavailable or diverged; exiting");
                                std::process::exit(1);
                            }
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
                ack.acknowledge();
            }
        });
        Self { sender }
    }
}

impl Reporter for Finalizer {
    type Activity = Update<Block>;

    fn report(&mut self, activity: Self::Activity) -> Feedback {
        match activity {
            Update::Block(block, ack) => {
                if self.sender.send((block, ack)).is_err() {
                    return Feedback::Closed;
                }
            }
            Update::Tip(round, height, digest) => {
                debug!(%round, height = height.get(), %digest, "finalized tip");
            }
        }
        Feedback::Ok
    }
}
