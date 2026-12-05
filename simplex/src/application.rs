//! Glue between simplex/marshal and the generic ABCI [`Driver`].
//!
//! - [`App`] implements [`commonware_consensus::Application`]: it builds blocks from the ABCI
//!   mempool (`PrepareProposal`) plus an [`Attestation`] of the latest executed block, pending
//!   double-signing evidence, registry transactions and (in an epoch's last block) the next
//!   epoch's configuration, and verifies all of it before voting. It is wrapped by marshal's
//!   [`Inline`](commonware_consensus::marshal::standard::Inline) adapter.
//! - [`Executor`] executes finalized blocks *in height order* through the driver
//!   (`ProcessProposal` + `FinalizeBlock` + `Commit`): it converts the attestation into
//!   `decided_last_commit`, evidence into ABCI `misbehavior`, applies registry transactions,
//!   records epoch configurations, halts on state divergence and triggers epoch transitions.

use crate::{
    block::{Attestation, Block, MAX_BLOCK_BYTES, MAX_TX_BYTES, MAX_TXS, Scheme},
    config::{EpochConfig, Key, MAX_REGISTRY_TXS, Registry, RegistryTx},
    epochs::{EnterEpoch, EpochSet, Epochs},
    evidence::{EvidencePool, MAX_EVIDENCE},
};
use bytes::Bytes;
use commonware_abci::{
    CommitVote, Driver, FinalizedBlock, Misbehavior, ProposalContext, TxHash, tx_hash,
};
use commonware_actor::Feedback;
use commonware_codec::{DecodeExt as _, Encode as _};
use commonware_consensus::{
    Epochable as _, Heightable, Reporter,
    marshal::{Update, ancestry::Ancestry, core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::types::{Context, Finalize},
    types::{Epoch, Height},
};
use commonware_cryptography::{Digested, Digestible, certificate::Provider as _, ed25519, sha256};
use commonware_parallel::Sequential;
use commonware_runtime::Clock;
use commonware_utils::{Acknowledgement as _, acknowledgement::Exact};
use futures::StreamExt as _;
use rand_core::CryptoRng;
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, error, info, warn};

/// Maximum tolerated clock drift for proposal timestamps.
const MAX_DRIFT_MS: u64 = 5_000;

/// How many not-yet-executed ancestors to scan when de-duplicating mempool transactions.
const MAX_PENDING_ANCESTORS: usize = 32;

/// How far below its executed height a proposer searches for a stored finalization to attest.
const MAX_ATTEST_SEARCH: u64 = 16;

const REGISTRY_KEY: &str = "simplex/registry";

pub fn digest_bytes(d: &sha256::Digest) -> [u8; 32] {
    d.as_ref().try_into().expect("sha256 digest is 32 bytes")
}

// ---------------------------------------------------------------------------------------------
// Registry state and pool
// ---------------------------------------------------------------------------------------------

/// Registry state after executing `height` (consensus height).
#[derive(Clone, Debug, Default)]
pub struct RegistryState {
    pub height: u64,
    pub registry: Registry,
}

impl RegistryState {
    pub fn load(driver: &Driver) -> Option<Self> {
        let b = driver.get_meta(REGISTRY_KEY)?;
        let height = u64::from_be_bytes(b.get(..8)?.try_into().ok()?);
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
    /// Add a transaction (signature checked). Local submissions are gossiped to peers.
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

    /// Drop transactions whose nonce has been used.
    pub fn prune(&self, registry: &Registry) {
        self.inner
            .lock()
            .unwrap()
            .retain(|_, t| t.nonce > registry.nonces.get(&t.signer).copied().unwrap_or(0));
    }
}

/// State shared by the application, the executor and the RPC extension.
#[derive(Clone)]
pub struct Shared {
    pub driver: Driver,
    pub epochs: Epochs,
    pub evidence: EvidencePool,
    pub registry_pool: RegistryPool,
    pub registry: Arc<Mutex<RegistryState>>,
}

impl Shared {
    pub fn chain_id(&self) -> String {
        self.driver.chain_id().to_string()
    }
}

// ---------------------------------------------------------------------------------------------
// Application (propose / verify)
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
pub struct App {
    shared: Shared,
    marshal: MarshalMailbox<Scheme, Standard<Block>>,
    /// ABCI height of consensus height 0 (`initial_height - 1`).
    offset: i64,
    /// Target interval between blocks.
    block_time: Duration,
    /// Max time to wait for the parent to be executed before calling PrepareProposal.
    parent_wait: Duration,
}

impl App {
    pub fn new(
        shared: Shared,
        marshal: MarshalMailbox<Scheme, Standard<Block>>,
        block_time: Duration,
        parent_wait: Duration,
    ) -> Self {
        let offset = shared.driver.genesis().initial_height - 1;
        Self {
            shared,
            marshal,
            offset,
            block_time,
            parent_wait,
        }
    }

    fn driver(&self) -> &Driver {
        &self.shared.driver
    }

    fn epochs(&self) -> &Epochs {
        &self.shared.epochs
    }

    fn abci(&self, h: Height) -> i64 {
        self.offset + h.get() as i64
    }

    /// Attest the highest executed block above `parent_attested` that has a stored
    /// finalization.
    async fn attestation<R: CryptoRng>(
        &self,
        rng: &mut R,
        parent_attested: Height,
        height: Height,
    ) -> Option<Attestation> {
        let executed = self.driver().state().height - self.offset;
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
            let app_hash = self.driver().app_hash_at(self.abci(k))?;
            // Add the finalize votes that arrived after the certificate was formed.
            let in_cert: HashSet<u32> = finalization
                .certificate
                .signers
                .iter()
                .map(|p| p.get())
                .collect();
            let scheme = self.epochs().scheme(finalization.epoch());
            let mut late_votes = Vec::new();
            if let Some(scheme) = scheme {
                for v in self.shared.evidence.finalize_votes(&finalization.proposal) {
                    if in_cert.contains(&v.signer.get()) {
                        continue;
                    }
                    let vote = Finalize {
                        proposal: finalization.proposal.clone(),
                        attestation: v,
                    };
                    if vote.verify(rng, scheme.as_ref(), &Sequential) {
                        late_votes.push(vote.attestation);
                    }
                }
            }
            late_votes.sort_by_key(|v| v.signer);
            return Some(Attestation {
                height: k,
                app_hash,
                finalization,
                late_votes,
            });
        }
        None
    }

    /// Wait until the app has executed `height` (ABCI).
    async fn wait_executed(&self, height: i64) {
        while !self
            .driver()
            .wait_for_height(height, Duration::from_secs(60))
            .await
        {
            debug!(height, "waiting for execution");
        }
    }

    /// Check an attestation against local state. Waits until the attested height is executed.
    async fn check_attestation<E: CryptoRng>(&self, rng: &mut E, a: &Attestation) -> bool {
        let abci_height = self.abci(a.height);
        // The attested block is finalized (the proposer executed it), so we will execute it too.
        self.wait_executed(abci_height).await;
        let Some(local_hash) = self.driver().block_hash_at(abci_height) else {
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
        match self.driver().app_hash_at(abci_height) {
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
        let epoch = self.epochs().epoch_of(a.height);
        if a.finalization.epoch() != epoch {
            warn!(
                height = abci_height,
                "attestation finalization from wrong epoch"
            );
            return false;
        }
        let Some(scheme) = self.epochs().scheme(epoch) else {
            return false;
        };
        if !a.finalization.verify(rng, scheme.as_ref(), &Sequential) {
            return false;
        }
        // Late votes: distinct signers outside the certificate, each a valid finalize signature.
        let mut seen: HashSet<u32> = a
            .finalization
            .certificate
            .signers
            .iter()
            .map(|p| p.get())
            .collect();
        a.late_votes.iter().all(|v| {
            seen.insert(v.signer.get())
                && Finalize {
                    proposal: a.finalization.proposal.clone(),
                    attestation: v.clone(),
                }
                .verify(rng, scheme.as_ref(), &Sequential)
        })
    }

    /// Configuration of `epoch` (waiting for the app to execute its config height).
    async fn next_config(&self, epoch: Epoch, wait: Option<Duration>) -> Option<EpochConfig> {
        let start = tokio::time::Instant::now();
        loop {
            if let Some(c) = self.epochs().config(epoch) {
                return Some(c);
            }
            if wait.is_some_and(|w| start.elapsed() > w) {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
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
        (mut runtime, context): (E, Self::Context),
        mut ancestry: impl Ancestry<Self::Block>,
        _input: (),
    ) -> Option<Digested<Self::Block>> {
        let parent = ancestry.next().await?;
        let height = parent.height().next();
        let abci_height = self.abci(height);
        let epoch = context.round.epoch();
        let set = self.epochs().ensure(epoch).ok()?;
        let proposer = set.members.consensus_of(&context.leader)?;

        // Pace block production (like CometBFT's `timeout_commit`).
        let target = parent.inner().timestamp + self.block_time.as_millis() as u64;
        let now = Driver::now_ms();
        if target > now {
            runtime.sleep(Duration::from_millis(target - now)).await;
        }

        // The last block of an epoch commits to the next epoch's configuration.
        let config = if height == self.epochs().last(epoch) {
            match self
                .next_config(epoch.next(), Some(Duration::from_secs(5)))
                .await
            {
                Some(c) => Some(c),
                None => {
                    warn!(
                        height = abci_height,
                        "next epoch config not available, not proposing"
                    );
                    return None;
                }
            }
        } else {
            None
        };

        // Transactions already included in ancestors that the app has not executed yet must not
        // be proposed again (they are only removed from the mempool on commit).
        let mut exclude: HashSet<TxHash> = HashSet::new();
        let executed = self.driver().state().height;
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
        let ctx = ProposalContext {
            height: abci_height,
            time_ms: timestamp,
            proposer,
            parent_hash: digest_bytes(&parent.digest()),
            hash: None,
        };
        let txs = self
            .driver()
            .build_proposal(&ctx, &exclude, self.parent_wait)
            .await;
        let attestation = self
            .attestation(&mut runtime, parent.inner().attested, height)
            .await;
        let attested = attestation
            .as_ref()
            .map(|a| a.height)
            .unwrap_or(parent.inner().attested);

        // Evidence from this or the previous epoch that we can verify.
        let evidence: Vec<_> = self
            .shared
            .evidence
            .pending(epoch.get().saturating_sub(1), MAX_EVIDENCE)
            .into_iter()
            .filter(|e| {
                self.epochs()
                    .scheme(Epoch::new(e.epoch()))
                    .is_some_and(|s| e.verify(&mut runtime, &s))
            })
            .collect();

        let registry = {
            let state = self.shared.registry.lock().unwrap();
            self.shared.registry_pool.candidates(
                self.driver().chain_id(),
                &state.registry,
                |k| set.is_validator(k),
                MAX_REGISTRY_TXS,
            )
        };

        let block = Block::with_payload(
            parent.digest(),
            height,
            timestamp,
            proposer,
            txs,
            attested,
            attestation,
            evidence,
            registry,
            config,
        );
        let digest = block.digest();
        info!(
            height = abci_height,
            view = %context.round,
            txs = block.txs.len(),
            attested = self.abci(attested),
            evidence = block.evidence.len(),
            registry = block.registry.len(),
            next_config = block.config.is_some(),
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
        let epoch = context.round.epoch();
        let Ok(set) = self.epochs().ensure(epoch) else {
            warn!(height = abci_height, %epoch, "rejecting block: unknown epoch");
            return false;
        };

        // Consensus-level checks (deterministic).
        if Some(b.proposer) != set.members.consensus_of(&context.leader) {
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
        for e in &b.evidence {
            let ev_epoch = e.epoch();
            if ev_epoch > epoch.get() || ev_epoch + 1 < epoch.get() {
                warn!(
                    height = abci_height,
                    "rejecting block: evidence too old or from the future"
                );
                return false;
            }
            let Some(scheme) = self.epochs().scheme(Epoch::new(ev_epoch)) else {
                return false;
            };
            if !e.verify(&mut runtime, &scheme) {
                warn!(height = abci_height, "rejecting block: invalid evidence");
                return false;
            }
        }
        let chain_id = self.driver().chain_id().to_string();
        if b.registry.iter().any(|t| !t.verify_signature(&chain_id)) {
            warn!(
                height = abci_height,
                "rejecting block: invalid registry tx signature"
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

        // Next-epoch configuration: required (and must match ours) in the epoch's last block.
        if b.height == self.epochs().last(epoch) {
            let Some(committed) = &b.config else {
                warn!(
                    height = abci_height,
                    "rejecting block: missing next epoch config"
                );
                return false;
            };
            let Some(local) = self.next_config(epoch.next(), None).await else {
                return false;
            };
            if *committed != local {
                error!(
                    height = abci_height,
                    "rejecting block: next epoch config mismatch"
                );
                return false;
            }
        } else if b.config.is_some() {
            warn!(
                height = abci_height,
                "rejecting block: unexpected epoch config"
            );
            return false;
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

// ---------------------------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------------------------

/// Executes finalized blocks delivered by marshal (in order, at least once).
#[derive(Clone)]
pub struct Finalizer {
    sender: mpsc::UnboundedSender<(Digested<Block>, Exact)>,
}

/// State owned by the finalizer task.
#[derive(Clone)]
pub struct Executor {
    shared: Shared,
    offset: i64,
}

/// Map a certificate's signers to `decided_last_commit` votes of the epoch's validators.
fn commit_votes(set: &EpochSet, signers: impl Iterator<Item = u32>) -> Vec<CommitVote> {
    let signers: HashSet<u32> = signers.collect();
    set.members
        .consensus
        .iter()
        .zip(set.members.powers.iter())
        .enumerate()
        .map(|(i, (key, power))| CommitVote {
            public_key: *key,
            power: *power as i64,
            signed: signers.contains(&(i as u32)),
        })
        .collect()
}

impl Executor {
    pub fn new(shared: Shared) -> Self {
        let offset = shared.driver.genesis().initial_height - 1;
        Self { shared, offset }
    }

    fn driver(&self) -> &Driver {
        &self.shared.driver
    }

    fn epochs(&self) -> &Epochs {
        &self.shared.epochs
    }

    /// `decided_last_commit` votes from a block's attestation.
    fn last_commit(&self, a: &Attestation) -> anyhow::Result<Vec<CommitVote>> {
        let set = self.epochs().ensure(self.epochs().epoch_of(a.height))?;
        Ok(commit_votes(&set, a.signers()))
    }

    fn misbehavior(&self, b: &Block, abci_height: i64) -> Vec<Misbehavior> {
        let mut out = Vec::new();
        for e in &b.evidence {
            let Some(set) = self.epochs().set(Epoch::new(e.epoch())) else {
                continue;
            };
            let i = e.signer() as usize;
            let (Some(key), Some(power)) =
                (set.members.consensus.get(i), set.members.powers.get(i))
            else {
                continue;
            };
            if out.iter().any(|m: &Misbehavior| m.public_key == *key) {
                continue;
            }
            out.push(Misbehavior {
                public_key: *key,
                power: *power as i64,
                // The infraction happened while building on the parent of this block.
                height: (abci_height - 1).max(self.offset + 1),
                time_ms: b.timestamp,
                total_power: set.members.total_power() as i64,
            });
        }
        out
    }

    /// Execute one finalized block. Returns the epoch to enter if it was an epoch's last block.
    pub async fn execute(&self, block: &Digested<Block>) -> anyhow::Result<Option<Epoch>> {
        let b = block.inner();
        if b.height.is_zero() {
            return Ok(None);
        }
        let abci_height = self.offset + b.height.get() as i64;
        if abci_height <= self.driver().state().height {
            debug!(height = abci_height, "block already executed");
            return Ok(None);
        }
        let epoch = self.epochs().epoch_of(b.height);
        let set = self.epochs().ensure(epoch)?;

        let last_commit = match &b.attestation {
            Some(a) => {
                // Divergence check: this block is final, so validators holding > 2/3 of the
                // stake agreed that the attested height produced `a.app_hash`.
                let k = self.offset + a.height.get() as i64;
                if let Some(local) = self.driver().app_hash_at(k)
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
        let misbehavior = self.misbehavior(b, abci_height);

        // Registry transactions (persisted before Commit, idempotent by height).
        {
            let mut state = self.shared.registry.lock().unwrap();
            if state.height < b.height.get() {
                let chain_id = self.driver().chain_id().to_string();
                for tx in &b.registry {
                    match state.registry.apply(&chain_id, tx, |k| set.is_validator(k)) {
                        Ok(()) => info!(
                            height = abci_height,
                            signer = hex::encode(tx.signer),
                            action = ?tx.action,
                            "registry updated"
                        ),
                        Err(reason) => debug!(height = abci_height, reason, "registry tx skipped"),
                    }
                }
                state.height = b.height.get();
                state.persist(self.driver())?;
            }
            if b.height == self.epochs().config_height(epoch) {
                self.epochs().store_registry_at(epoch, &state.registry)?;
            }
            self.shared.registry_pool.prune(&state.registry);
        }
        if b.height == self.epochs().last(epoch) {
            self.epochs().store_boundary(epoch.next(), block.digest())?;
        }

        let finalized = FinalizedBlock {
            height: abci_height,
            time_ms: b.timestamp,
            hash: digest_bytes(&block.digest()),
            proposer: b.proposer,
            txs: b.txs.clone(),
            last_commit,
            misbehavior,
        };
        self.driver().finalize(finalized).await?;
        for e in &b.evidence {
            self.shared.evidence.mark_committed(e);
        }

        // Epoch boundary: the block committed to the next epoch's configuration, which must be
        // the one we derived ourselves.
        if b.height == self.epochs().last(epoch) {
            let next = epoch.next();
            let local = self.epochs().config(next);
            if b.config.is_none() || b.config != local {
                error!(
                    height = abci_height,
                    "STATE DIVERGENCE: finalized next-epoch config differs from ours; halting"
                );
                std::process::exit(2);
            }
            self.epochs().ensure(next)?;
            return Ok(Some(next));
        }
        Ok(None)
    }

    /// Re-execute finalized blocks the app is missing (e.g. its data directory was restored from
    /// an older backup) from marshal's archive, up to marshal's processed height.
    pub async fn replay(
        &self,
        marshal: &MarshalMailbox<Scheme, Standard<Block>>,
    ) -> anyhow::Result<()> {
        let Some(processed) = marshal.get_processed().await else {
            return Ok(());
        };
        let target = processed.height().get() as i64;
        let start = self.driver().state().height - self.offset + 1;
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

/// Initialize consensus metadata for a chain starting from genesis (idempotent).
pub fn init_genesis(shared: &Shared) -> anyhow::Result<()> {
    let epochs = &shared.epochs;
    let offset = shared.driver.genesis().initial_height - 1;
    let genesis_registry = epochs.chain.genesis_registry();
    if epochs.config(Epoch::zero()).is_none() {
        let validators = shared.driver.validators_at(offset)?;
        epochs.store_config(
            Epoch::zero(),
            &EpochConfig::new(&validators, genesis_registry.clone()),
        )?;
        epochs.store_registry_at(Epoch::zero(), &genesis_registry)?;
    }
    let mut state = shared.registry.lock().unwrap();
    if state.height == 0 && state.registry == Registry::default() {
        state.registry = genesis_registry;
        state.persist(&shared.driver)?;
    }
    Ok(())
}
