//! Glue between simplex/marshal and the generic ABCI [`Driver`].
//!
//! - [`App`] implements [`commonware_consensus::Application`]: it builds blocks from the ABCI
//!   mempool (`PrepareProposal`) plus an [`Attestation`] of the latest executed block, and
//!   verifies proposals (structure, timestamps, attestation certificate and app hash). It is
//!   wrapped by marshal's [`Inline`](commonware_consensus::marshal::standard::Inline) adapter,
//!   which turns it into the simplex `Automaton`/`Relay`/`Reporter` and disseminates blocks.
//! - [`Finalizer`] receives finalized blocks from marshal *in height order* and executes them
//!   through the driver (`ProcessProposal` + `FinalizeBlock` + `Commit`), converting the block's
//!   attestation into `decided_last_commit`, halting on state divergence, and triggering epoch
//!   transitions. Each block is acknowledged only after the app has committed it.

use crate::{
    block::{Attestation, Block, MAX_BLOCK_BYTES, MAX_TX_BYTES, MAX_TXS, Scheme},
    epochs::{EnterEpoch, Epochs},
};
use commonware_abci::{CommitVote, Driver, FinalizedBlock, ProposalContext, TxHash, tx_hash};
use commonware_actor::Feedback;
use commonware_consensus::{
    Epochable as _, Heightable, Reporter,
    marshal::{Update, ancestry::Ancestry, core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::types::Context,
    types::{Epoch, Epocher as _, Height},
};
use commonware_cryptography::{Digested, Digestible, ed25519, sha256};
use commonware_parallel::Sequential;
use commonware_runtime::Clock;
use commonware_utils::{Acknowledgement as _, acknowledgement::Exact};
use futures::StreamExt as _;
use rand_core::CryptoRng;
use std::{collections::HashSet, time::Duration};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Maximum tolerated clock drift for proposal timestamps.
const MAX_DRIFT_MS: u64 = 5_000;

/// How many not-yet-executed ancestors to scan when de-duplicating mempool transactions.
const MAX_PENDING_ANCESTORS: usize = 32;

/// How far below its executed height a proposer searches for a stored finalization to attest.
const MAX_ATTEST_SEARCH: u64 = 16;

pub fn key_bytes(pk: &ed25519::PublicKey) -> [u8; 32] {
    pk.as_ref()
        .try_into()
        .expect("ed25519 public key is 32 bytes")
}

pub fn digest_bytes(d: &sha256::Digest) -> [u8; 32] {
    d.as_ref().try_into().expect("sha256 digest is 32 bytes")
}

#[derive(Clone)]
pub struct App {
    driver: Driver,
    marshal: MarshalMailbox<Scheme, Standard<Block>>,
    epochs: Epochs,
    /// ABCI height of consensus height 0 (`initial_height - 1`).
    offset: i64,
    /// Target interval between blocks.
    block_time: Duration,
    /// Max time to wait for the parent to be executed before calling PrepareProposal.
    parent_wait: Duration,
}

impl App {
    pub fn new(
        driver: Driver,
        marshal: MarshalMailbox<Scheme, Standard<Block>>,
        epochs: Epochs,
        block_time: Duration,
        parent_wait: Duration,
    ) -> Self {
        let offset = driver.genesis().initial_height - 1;
        Self {
            driver,
            marshal,
            epochs,
            offset,
            block_time,
            parent_wait,
        }
    }

    fn abci(&self, h: Height) -> i64 {
        self.offset + h.get() as i64
    }

    /// Attest the highest executed block above `parent_attested` that has a stored
    /// finalization.
    async fn attestation(&self, parent_attested: Height, height: Height) -> Option<Attestation> {
        let executed = self.driver.state().height - self.offset;
        if executed <= 0 {
            return None;
        }
        let top = (executed as u64).min(height.get().saturating_sub(1));
        let bottom = parent_attested.get() + 1;
        if top < bottom {
            return None;
        }
        for k in (bottom..=top).rev().take(MAX_ATTEST_SEARCH as usize) {
            let k = Height::new(k);
            let Some(finalization) = self.marshal.get_finalization(k).await else {
                continue;
            };
            let app_hash = self.driver.app_hash_at(self.abci(k))?;
            return Some(Attestation {
                height: k,
                app_hash,
                finalization,
            });
        }
        None
    }

    /// Check an attestation against local state. Waits until the attested height is executed.
    async fn check_attestation<E: CryptoRng>(&self, rng: &mut E, a: &Attestation) -> bool {
        let abci_height = self.abci(a.height);
        // The attested block is finalized (the proposer executed it), so we will execute it too.
        while !self
            .driver
            .wait_for_height(abci_height, Duration::from_secs(60))
            .await
        {
            debug!(height = abci_height, "waiting to execute attested height");
        }
        let Some(local_hash) = self.driver.block_hash_at(abci_height) else {
            warn!(height = abci_height, "attested height not in local index");
            return false;
        };
        if digest_bytes(&a.finalization.proposal.payload) != local_hash {
            warn!(
                height = abci_height,
                "attestation certifies a different block"
            );
            return false;
        }
        match self.driver.app_hash_at(abci_height) {
            Some(h) if h == a.app_hash => {}
            other => {
                error!(
                    height = abci_height,
                    local = other.map(hex::encode_upper),
                    attested = hex::encode_upper(&a.app_hash),
                    "app hash mismatch with proposer's attestation"
                );
                return false;
            }
        }
        let epoch = self.epochs.epoch_of(a.height);
        if a.finalization.epoch() != epoch {
            warn!(
                height = abci_height,
                "attestation finalization from wrong epoch"
            );
            return false;
        }
        let Ok(_) = self.epochs.ensure(epoch) else {
            return false;
        };
        let scheme = commonware_cryptography::certificate::Provider::scheme(&self.epochs, epoch)
            .expect("ensured");
        a.finalization.verify(rng, scheme.as_ref(), &Sequential)
    }
}

impl<E> commonware_consensus::Application<E> for App
where
    E: Clock + CryptoRng + Send + Sync + 'static,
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
        let abci_height = self.abci(height);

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
            if self.abci(b.inner().height) <= executed || scanned >= MAX_PENDING_ANCESTORS {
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
        let attestation = self.attestation(parent.inner().attested, height).await;
        let attested = attestation
            .as_ref()
            .map(|a| a.height)
            .unwrap_or(parent.inner().attested);
        let block = Block::new(
            parent.digest(),
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
        );
        let digest = block.digest();
        info!(
            height = abci_height,
            view = %context.round,
            txs = block.txs.len(),
            attested = self.abci(attested),
            %digest,
            "proposed block"
        );
        Some(Digested::precomputed(block, digest))
    }

    async fn verify(
        &mut self,
        (mut runtime, context): (E, Self::Context),
        mut ancestry: impl Ancestry<Self::Block>,
    ) -> bool {
        let Some(block) = ancestry.next().await else {
            return futures::future::pending().await;
        };
        let Some(parent) = ancestry.next().await else {
            return futures::future::pending().await;
        };
        let b = block.inner();
        let p = parent.inner();
        let abci_height = self.abci(b.height);

        // Consensus-level checks (deterministic).
        if b.proposer != key_bytes(&context.leader) {
            warn!(
                height = abci_height,
                "rejecting block: proposer is not the view leader"
            );
            return false;
        }
        if b.timestamp < p.timestamp {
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
        match &b.attestation {
            Some(a) => {
                if a.height <= p.attested || a.height >= b.height || b.attested != a.height {
                    warn!(
                        height = abci_height,
                        "rejecting block: invalid attestation height"
                    );
                    return false;
                }
            }
            None => {
                if b.attested != p.attested {
                    warn!(
                        height = abci_height,
                        "rejecting block: attested height changed"
                    );
                    return false;
                }
            }
        }

        // A timestamp from the future may become valid later: wait instead of rejecting.
        let now = Driver::now_ms();
        if b.timestamp > now + MAX_DRIFT_MS {
            runtime
                .sleep(Duration::from_millis(b.timestamp - now - MAX_DRIFT_MS))
                .await;
        }

        // State check: the attested app hash must match ours.
        if let Some(a) = &b.attestation
            && !self.check_attestation(&mut runtime, a).await
        {
            return false;
        }
        debug!(height = abci_height, "verified block");
        true
    }
}

/// Executes finalized blocks delivered by marshal (in order, at least once).
#[derive(Clone)]
pub struct Finalizer {
    sender: mpsc::UnboundedSender<(Digested<Block>, Exact)>,
}

/// State owned by the finalizer task.
pub struct Executor {
    driver: Driver,
    epochs: Epochs,
    offset: i64,
}

impl Executor {
    pub fn new(driver: Driver, epochs: Epochs) -> Self {
        let offset = driver.genesis().initial_height - 1;
        Self {
            driver,
            epochs,
            offset,
        }
    }

    /// `decided_last_commit` votes from a block's attestation.
    fn last_commit(&self, a: &Attestation) -> anyhow::Result<Vec<CommitVote>> {
        let epoch = self.epochs.epoch_of(a.height);
        let set = self.epochs.ensure(epoch)?;
        let signers: HashSet<u32> = a
            .finalization
            .certificate
            .signers
            .iter()
            .map(|p| p.get())
            .collect();
        Ok(set
            .participants
            .iter()
            .zip(set.powers.iter())
            .enumerate()
            .map(|(i, (pk, power))| CommitVote {
                public_key: key_bytes(pk),
                power: *power,
                signed: signers.contains(&(i as u32)),
            })
            .collect())
    }

    /// Execute one finalized block. Returns the epoch to enter if it was an epoch's last block.
    pub async fn execute(&self, block: &Digested<Block>) -> anyhow::Result<Option<Epoch>> {
        let b = block.inner();
        if b.height.is_zero() {
            return Ok(None);
        }
        let abci_height = self.offset + b.height.get() as i64;
        let last_commit = match &b.attestation {
            Some(a) => {
                // Divergence check: this block is final, so 2f+1 validators agreed that the
                // attested height produced `a.app_hash`. If we computed something else, our state
                // is not the canonical one and we must not continue.
                let k = self.offset + a.height.get() as i64;
                if let Some(local) = self.driver.app_hash_at(k)
                    && local != a.app_hash
                {
                    error!(
                        height = k,
                        local = hex::encode_upper(&local),
                        canonical = hex::encode_upper(&a.app_hash),
                        "STATE DIVERGENCE: local app hash differs from the finalized attestation; halting"
                    );
                    std::process::exit(2);
                }
                self.last_commit(a)?
            }
            None => Vec::new(),
        };
        let finalized = FinalizedBlock {
            height: abci_height,
            time_ms: b.timestamp,
            hash: digest_bytes(&block.digest()),
            proposer: b.proposer,
            txs: b.txs.clone(),
            last_commit,
        };
        self.driver.finalize(finalized).await?;

        // Epoch boundary: register the next epoch's participants (derived from the state we just
        // committed) and ask the orchestrator to move to it.
        let epoch = self.epochs.epoch_of(b.height);
        if self.epochs.epocher().last(epoch) == Some(b.height) {
            let next = epoch.next();
            self.epochs.ensure(next)?;
            return Ok(Some(next));
        }
        Ok(None)
    }

    /// Re-execute finalized blocks the app is missing (e.g. its data directory was restored from
    /// an older snapshot) from marshal's archive, up to marshal's processed height.
    pub async fn replay(
        &self,
        marshal: &MarshalMailbox<Scheme, Standard<Block>>,
    ) -> anyhow::Result<()> {
        let Some(processed) = marshal.get_processed().await else {
            return Ok(());
        };
        let target = processed.height().get() as i64;
        let start = self.driver.state().height - self.offset + 1;
        if start > target {
            return Ok(());
        }
        info!(
            from = self.offset + start,
            to = self.offset + target,
            "app is behind consensus; replaying finalized blocks"
        );
        for h in start..=target {
            let block = marshal
                .get_block(Height::new(h as u64))
                .await
                .ok_or_else(|| anyhow::anyhow!("finalized block {h} missing from archive"))?;
            self.execute(&block).await?;
        }
        Ok(())
    }
}

impl Finalizer {
    /// Create the reporter and the receiving end consumed by [`Finalizer::run`].
    pub fn new() -> (Self, mpsc::UnboundedReceiver<(Digested<Block>, Exact)>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Self { sender }, receiver)
    }

    /// Execute finalized blocks forever, acknowledging each one after it is committed.
    pub fn run(
        executor: Executor,
        mut receiver: mpsc::UnboundedReceiver<(Digested<Block>, Exact)>,
        enter_epoch: EnterEpoch,
    ) {
        tokio::spawn(async move {
            while let Some((block, ack)) = receiver.recv().await {
                let mut attempts = 0;
                loop {
                    match executor.execute(&block).await {
                        Ok(next) => {
                            if let Some(epoch) = next {
                                let _ = enter_epoch.send(epoch);
                            }
                            break;
                        }
                        Err(err) => {
                            attempts += 1;
                            error!(
                                ?err,
                                height = block.inner().height.get(),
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
