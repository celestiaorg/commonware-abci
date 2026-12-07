//! Epochs: dynamic, stake-weighted validator sets for simplex.
//!
//! Heights are split into fixed-length epochs (`simplex.epoch_length` in genesis) that end at
//! ABCI heights divisible by the length ([`AlignedEpocher`]).
//!
//! - The configuration of epoch `e + 1` ([`EpochConfig`]: app validator set with voting power +
//!   consensus registry) is the state *after executing the last block of epoch `e`*, so changes
//!   made anywhere in epoch `e` take effect in epoch `e + 1`. It is certified by the outgoing
//!   validators in the first block of epoch `e + 1` (see [`crate::transition`]). Snapshot heights
//!   (`snapshot-interval = epoch_length`) are exactly these heights.
//! - Each epoch runs its own simplex engine ([`Orchestrator`]) on per-epoch p2p sub-channels.
//!   Participants are identified by their **node (p2p) keys** and sign with their **consensus
//!   keys**; certificates need more than 2/3 of the **stake** (vendored Commonware patch), and
//!   leaders are elected proportionally to stake ([`Weighted`]).
//! - Observers (full nodes) come from the committed registry and are tracked as secondary peers.

use crate::{
    block::{Block, Scheme},
    byzantine,
    config::{ChainConfig, EpochConfig, Key, Members, Registry, key_bytes},
    evidence::EvidencePool,
    transition::{AlignedEpocher, Statement, Transition, config_digest},
};
use commonware_abci::Driver;
use commonware_codec::{DecodeExt as _, Encode as _};
use commonware_consensus::{
    CertifiableAutomaton, Relay, Reporter, Reporters,
    marshal::{core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::{
        self, ForwardPolicy, Plan, SkipPolicy,
        elector::{self, Elector, Scheduled, Terms},
        types::{Activity, Context},
    },
    types::{Epoch, Epocher, Height, Participant, Round, ViewDelta},
};
use commonware_cryptography::{
    Digestible as _, Signer as _,
    certificate::{Provider, Scoped},
    ed25519,
    sha256::Digest,
};
use commonware_p2p::{
    Blocker, Manager, Receiver, Sender, TrackedPeers,
    utils::mux::{Builder as _, MuxHandle, Muxer},
};
use commonware_parallel::Sequential;
use commonware_runtime::{
    Clock, Handle, Metrics, Network, Spawner, Storage, buffer::paged::CacheRef,
};
use commonware_utils::{NZDuration, ordered::Set, vec::NonEmptyVec};
use rand_core::CryptoRng;
use std::{
    collections::HashMap,
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Participants of one epoch.
#[derive(Debug)]
pub struct EpochSet {
    pub members: Members,
}

impl EpochSet {
    pub fn is_validator(&self, consensus: &[u8; 32]) -> bool {
        self.members.consensus.contains(consensus)
    }
}

struct EpochEntry {
    scheme: Arc<Scheme>,
    set: Arc<EpochSet>,
}

fn config_key(epoch: Epoch) -> String {
    format!("simplex/epoch/{}", epoch.get())
}

fn boundary_key(epoch: Epoch) -> String {
    format!("simplex/boundary/{}", epoch.get())
}

fn transition_key(epoch: Epoch) -> String {
    format!("simplex/transition/{}", epoch.get())
}

fn registry_at_key(epoch: Epoch) -> String {
    format!("simplex/registry_at/{}", epoch.get())
}

/// Registry of per-epoch configurations and signing schemes. Implements the certificate
/// [`Provider`] used by marshal (and by attestation/evidence verification).
#[derive(Clone)]
pub struct Epochs {
    inner: Arc<Mutex<HashMap<Epoch, EpochEntry>>>,
    driver: Driver,
    namespace: Arc<Vec<u8>>,
    /// Consensus (validator) key.
    signer: ed25519::PrivateKey,
    epocher: AlignedEpocher,
    pub chain: ChainConfig,
    offset: i64,
}

impl Epochs {
    pub fn new(
        driver: Driver,
        namespace: Vec<u8>,
        signer: ed25519::PrivateKey,
        chain: ChainConfig,
    ) -> Self {
        let offset = driver.genesis().initial_height - 1;
        let epocher = AlignedEpocher::new(
            NonZeroU64::new(chain.epoch_length)
                .expect("epoch length")
                .get(),
            offset,
        );
        Self {
            inner: Default::default(),
            driver,
            namespace: Arc::new(namespace),
            signer,
            epocher,
            chain,
            offset,
        }
    }

    pub fn epocher(&self) -> &AlignedEpocher {
        &self.epocher
    }

    pub fn abci(&self, h: Height) -> i64 {
        self.offset + h.get() as i64
    }

    /// Our consensus key.
    pub fn me(&self) -> [u8; 32] {
        key_bytes(&self.signer.public_key())
    }

    pub fn epoch_of(&self, height: Height) -> Epoch {
        self.epocher
            .containing(height)
            .expect("height covered")
            .epoch()
    }

    pub fn first(&self, epoch: Epoch) -> Height {
        self.epocher.first(epoch).expect("epoch covered")
    }

    pub fn last(&self, epoch: Epoch) -> Height {
        self.epocher.last(epoch).expect("epoch covered")
    }

    /// Height whose post-state defines the configuration of `epoch + 1`: its last block.
    pub fn config_height(&self, epoch: Epoch) -> Height {
        self.last(epoch)
    }

    pub fn chain_id(&self) -> &str {
        self.driver.chain_id()
    }

    // -- transitions --------------------------------------------------------------------------

    /// Our statement for entering `epoch` (> 0), once we have executed the previous epoch's last
    /// block.
    pub fn statement(&self, epoch: Epoch) -> Option<Statement> {
        let prev = epoch.previous()?;
        let last = self.last(prev);
        let abci = self.abci(last);
        if self.driver.state().height < abci || self.driver.awaiting_restore() {
            return None;
        }
        let block = Digest::from(self.driver.block_hash_at(abci)?);
        let app_hash = self.driver.app_hash_at(abci)?;
        let config = self.config(epoch)?;
        Some(Statement {
            epoch: epoch.get(),
            height: last.get(),
            block,
            app_hash,
            config: config_digest(&config),
        })
    }

    /// Our signed vote for entering `epoch`, if we were a validator of `epoch - 1`.
    pub fn transition_vote(&self, epoch: Epoch) -> Option<(Key, ed25519::Signature)> {
        let prev = self.config(epoch.previous()?)?;
        let me = self.me();
        if !prev.validators.iter().any(|(k, _)| *k == me) {
            return None;
        }
        let statement = self.statement(epoch)?;
        Some((me, statement.sign(self.chain_id(), &self.signer)))
    }

    /// Store a transition certificate (assembled locally, verified during state sync, or from a
    /// finalized block).
    pub fn store_transition(&self, t: &Transition) -> anyhow::Result<()> {
        self.driver
            .put_meta(&transition_key(Epoch::new(t.epoch)), &t.encode())
    }

    pub fn transition(&self, epoch: Epoch) -> Option<Transition> {
        let b = self.driver.get_meta(&transition_key(epoch))?;
        Transition::decode(bytes::Bytes::from(b)).ok()
    }

    // -- persistence --------------------------------------------------------------------------

    pub fn store_config(&self, epoch: Epoch, config: &EpochConfig) -> anyhow::Result<()> {
        self.driver.put_meta(&config_key(epoch), &config.encode())
    }

    /// Registry snapshot taken at `config_height(epoch)` (input of `config(epoch + 1)`).
    pub fn store_registry_at(&self, epoch: Epoch, registry: &Registry) -> anyhow::Result<()> {
        self.driver
            .put_meta(&registry_at_key(epoch), &registry.encode())
    }

    /// Digest of the last block of `epoch - 1` (the root of `epoch`).
    pub fn store_boundary(&self, epoch: Epoch, digest: Digest) -> anyhow::Result<()> {
        self.driver.put_meta(&boundary_key(epoch), digest.as_ref())
    }

    pub fn boundary_digest(&self, epoch: Epoch) -> Option<Digest> {
        let b = self.driver.get_meta(&boundary_key(epoch))?;
        Digest::decode(bytes::Bytes::from(b)).ok()
    }

    /// Configuration of `epoch`: stored, or computed from the state at
    /// `config_height(epoch - 1)` if that height has been executed.
    pub fn config(&self, epoch: Epoch) -> Option<EpochConfig> {
        if let Some(b) = self.driver.get_meta(&config_key(epoch)) {
            return EpochConfig::decode(bytes::Bytes::from(b)).ok();
        }
        let prev = epoch.previous()?;
        let height = self.abci(self.config_height(prev));
        if self.driver.state().height < height || self.driver.awaiting_restore() {
            return None;
        }
        let registry = Registry::decode(bytes::Bytes::from(
            self.driver.get_meta(&registry_at_key(prev))?,
        ))
        .ok()?;
        let validators = self.driver.validators_at(height).ok()?;
        let config = EpochConfig::new(&validators, registry);
        if let Err(err) = self.store_config(epoch, &config) {
            warn!(?err, "failed to persist epoch config");
        }
        Some(config)
    }

    /// Register `epoch` (idempotent). Fails if its configuration is not known yet.
    pub fn ensure(&self, epoch: Epoch) -> anyhow::Result<Arc<EpochSet>> {
        if let Some(e) = self.inner.lock().unwrap().get(&epoch) {
            return Ok(e.set.clone());
        }
        let config = self
            .config(epoch)
            .ok_or_else(|| anyhow::anyhow!("configuration of epoch {epoch} not known yet"))?;
        let members = config.members()?;
        let signing_keys = members
            .consensus
            .iter()
            .map(crate::config::to_public)
            .collect::<anyhow::Result<Vec<_>>>()?;
        let scheme = Scheme::with_signing_keys(
            &self.namespace,
            members.participants.clone(),
            signing_keys,
            Some(self.signer.clone()),
        )
        .with_weights(members.powers.clone());
        let set = Arc::new(EpochSet { members });
        info!(
            %epoch,
            participants = set.members.participants.len(),
            total_power = set.members.total_power(),
            observers = set.members.observers.len(),
            member = set.is_validator(&self.me()),
            "registered epoch"
        );
        self.inner.lock().unwrap().insert(
            epoch,
            EpochEntry {
                scheme: Arc::new(scheme),
                set: set.clone(),
            },
        );
        Ok(set)
    }

    pub fn set(&self, epoch: Epoch) -> Option<Arc<EpochSet>> {
        self.ensure(epoch).ok()
    }
}

impl Provider for Epochs {
    type Scope = Epoch;
    type Scheme = Scheme;

    fn scoped(&self, scope: Epoch) -> Option<Scoped<Scheme>> {
        self.scheme(scope).map(Scoped::scheme)
    }

    fn scheme(&self, scope: Epoch) -> Option<Arc<Scheme>> {
        if let Some(e) = self.inner.lock().unwrap().get(&scope) {
            return Some(e.scheme.clone());
        }
        self.ensure(scope).ok()?;
        self.inner
            .lock()
            .unwrap()
            .get(&scope)
            .map(|e| e.scheme.clone())
    }
}

// ---------------------------------------------------------------------------------------------
// Stake-weighted leader election
// ---------------------------------------------------------------------------------------------

/// Leader election proportional to stake (smooth weighted round robin, like CometBFT's proposer
/// priority), deterministic per (epoch, view).
#[derive(Clone)]
pub struct Weighted {
    pub weights: Vec<u64>,
}

#[derive(Clone)]
pub struct WeightedElector {
    schedule: Arc<Vec<Participant>>,
}

/// Maximum schedule length (weights are scaled down proportionally above this).
const MAX_SCHEDULE: u64 = 1000;

impl Weighted {
    pub fn schedule(weights: &[u64]) -> Vec<Participant> {
        let total: u64 = weights.iter().sum();
        let scaled: Vec<i64> = weights
            .iter()
            .map(|w| {
                if total > MAX_SCHEDULE {
                    ((*w as u128 * MAX_SCHEDULE as u128 / total as u128) as i64).max(1)
                } else {
                    *w as i64
                }
            })
            .collect();
        let sum: i64 = scaled.iter().sum();
        let mut current = vec![0i64; scaled.len()];
        let mut schedule = Vec::with_capacity(sum as usize);
        for _ in 0..sum {
            for (c, w) in current.iter_mut().zip(&scaled) {
                *c += w;
            }
            let (best, _) = current
                .iter()
                .enumerate()
                .max_by(|(ia, a), (ib, b)| a.cmp(b).then(ib.cmp(ia)))
                .expect("non-empty");
            current[best] -= sum;
            schedule.push(Participant::from_usize(best));
        }
        schedule
    }
}

impl elector::Config<Scheme> for Weighted {
    type Elector = WeightedElector;

    fn build(self, participants: &Set<ed25519::PublicKey>) -> WeightedElector {
        assert_eq!(
            participants.len(),
            self.weights.len(),
            "one weight per participant"
        );
        WeightedElector {
            schedule: Arc::new(Self::schedule(&self.weights)),
        }
    }
}

impl Elector<Scheme> for WeightedElector {
    type Mode = Scheduled;

    fn terms(&self) -> Terms {
        Terms::rotating()
    }

    fn elect(&self, round: Round, _: ()) -> Participant {
        let view = round.view().get();
        let idx = round.epoch().get().wrapping_add(view) % self.schedule.len() as u64;
        self.schedule[idx as usize]
    }
}

// ---------------------------------------------------------------------------------------------
// Orchestrator
// ---------------------------------------------------------------------------------------------

/// Simplex timing parameters shared by every epoch's engine.
#[derive(Clone)]
pub struct SimplexParams {
    pub block_time: Duration,
    pub mailbox_size: std::num::NonZeroUsize,
    pub io_buffer: std::num::NonZeroUsize,
    pub page_cache: CacheRef,
    /// TEST ONLY: sign a conflicting notarize for every notarize we send.
    pub equivocate: bool,
}

/// Requests to the orchestrator.
pub type EnterEpoch = mpsc::UnboundedSender<Epoch>;

/// Runs one simplex engine per epoch.
pub struct Orchestrator<E, O, A> {
    pub context: E,
    pub epochs: Epochs,
    pub oracle: O,
    pub marshal: MarshalMailbox<Scheme, Standard<Block>>,
    pub application: A,
    pub evidence: EvidencePool,
    pub params: SimplexParams,
    pub genesis: Digest,
}

impl<E, O, A> Orchestrator<E, O, A>
where
    E: Spawner + Metrics + Clock + Storage + Network + CryptoRng,
    O: Blocker<PublicKey = ed25519::PublicKey> + Manager<PublicKey = ed25519::PublicKey> + Clone,
    A: CertifiableAutomaton<Context = Context<Digest, ed25519::PublicKey>, Digest = Digest>
        + Relay<Digest = Digest, PublicKey = ed25519::PublicKey, Plan = Plan<ed25519::PublicKey>>
        + Reporter<Activity = Activity<Scheme, Digest>>,
{
    /// Start the orchestrator in `start` epoch. Returns the task handle.
    pub fn start<S, R>(
        mut self,
        start: Epoch,
        mut commands: mpsc::UnboundedReceiver<Epoch>,
        votes: (S, R),
        certificates: (S, R),
        resolver: (S, R),
    ) -> Handle<()>
    where
        S: Sender<PublicKey = ed25519::PublicKey>,
        R: Receiver<PublicKey = ed25519::PublicKey>,
    {
        let spawner = self.context.child("orchestrator");
        spawner.spawn(move |ctx| async move {
            self.context = ctx;
            let ctx = &self.context;
            let (mux, mut vote_mux, mut vote_backup) =
                Muxer::builder(ctx.child("vote_mux"), votes.0, votes.1)
                    .with_backup()
                    .build();
            mux.start();
            let (mux, mut cert_mux, mut cert_backup) =
                Muxer::builder(ctx.child("cert_mux"), certificates.0, certificates.1)
                    .with_backup()
                    .build();
            mux.start();
            let (mux, mut resolver_mux) = Muxer::new(ctx.child("resolver_mux"), resolver.0, resolver.1);
            mux.start();

            let mut active = loop {
                match self
                    .enter(start, &mut vote_mux, &mut cert_mux, &mut resolver_mux)
                    .await
                {
                    Ok(a) => break a,
                    Err(err) => {
                        warn!(?err, %start, "cannot enter start epoch yet, retrying");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            };
            loop {
                tokio::select! {
                    msg = vote_backup.recv() => {
                        let Some((their, (from, _))) = msg else { break };
                        self.hint(active.0, their, from);
                    }
                    msg = cert_backup.recv() => {
                        let Some((their, (from, _))) = msg else { break };
                        self.hint(active.0, their, from);
                    }
                    cmd = commands.recv() => {
                        let Some(epoch) = cmd else { break };
                        if epoch <= active.0 {
                            continue;
                        }
                        match self.enter(epoch, &mut vote_mux, &mut cert_mux, &mut resolver_mux).await {
                            Ok(next) => {
                                let (old, handle) = std::mem::replace(&mut active, next);
                                handle.abort();
                                info!(from = %old, to = %epoch, "epoch transition");
                            }
                            Err(err) => {
                                error!(?err, %epoch, "failed to enter epoch");
                                break;
                            }
                        }
                    }
                    res = &mut active.1 => {
                        error!(epoch = %active.0, ?res, "simplex engine stopped");
                        break;
                    }
                }
            }
        })
    }

    /// A peer sent consensus traffic for a later epoch: we probably missed our epoch's final
    /// block. Ask marshal to fetch its finalization from that peer.
    fn hint(&self, ours: Epoch, theirs: u64, from: ed25519::PublicKey) {
        let theirs = Epoch::new(theirs);
        if theirs <= ours {
            return;
        }
        let last = self.epochs.last(ours);
        debug!(%ours, %theirs, ?from, %last, "peer is ahead, fetching epoch boundary");
        self.marshal.hint_finalized(last, NonEmptyVec::new(from));
    }

    async fn enter<S>(
        &mut self,
        epoch: Epoch,
        votes: &mut MuxHandle<S>,
        certificates: &mut MuxHandle<S>,
        resolver: &mut MuxHandle<S>,
    ) -> anyhow::Result<(Epoch, Handle<()>)>
    where
        S: Sender<PublicKey = ed25519::PublicKey>,
    {
        let set = self.epochs.ensure(epoch)?;
        let scheme = self
            .epochs
            .scheme(epoch)
            .expect("ensured epoch has a scheme");
        let _ = self.oracle.track(
            epoch.get(),
            TrackedPeers::new(
                set.members.participants.clone(),
                set.members.observers.clone(),
            ),
        );

        // The epoch's root is the last block of the previous epoch (or genesis).
        let floor = match epoch.previous() {
            None => self.genesis,
            Some(prev) => match self.epochs.boundary_digest(epoch) {
                Some(d) => d,
                None => self
                    .marshal
                    .get_block(self.epochs.last(prev))
                    .await
                    .ok_or_else(|| anyhow::anyhow!("boundary block of epoch {epoch} unavailable"))?
                    .digest(),
            },
        };

        let block_time = self.params.block_time;
        let reporter: Reporters<A, EvidencePool> =
            Reporters::from((Some(self.application.clone()), Some(self.evidence.clone())));
        let engine = simplex::Engine::new(
            self.context.child("simplex").with_attribute("epoch", epoch),
            simplex::Config {
                scheme: scheme.as_ref().clone(),
                elector: Weighted {
                    weights: set.members.powers.clone(),
                },
                blocker: self.oracle.clone(),
                automaton: self.application.clone(),
                relay: self.application.clone(),
                reporter,
                strategy: Sequential,
                partition: format!("simplex-{epoch}"),
                mailbox_size: self.params.mailbox_size,
                epoch,
                floor: simplex::Floor::Genesis(floor),
                replay_buffer: self.params.io_buffer,
                write_buffer: self.params.io_buffer,
                page_cache: self.params.page_cache.clone(),
                leader_timeout: block_time + Duration::from_secs(2),
                certification_timeout: block_time + Duration::from_secs(3),
                timeout_retry: Duration::from_secs(1),
                view_retention: ViewDelta::new(10),
                skip: SkipPolicy::Enabled {
                    timeout: block_time + Duration::from_secs(10),
                    budget: simplex::SkipBudget::Participants,
                },
                fetch_timeout: NZDuration!(Duration::from_secs(1)),
                fetch_retry_delay: Duration::from_millis(100),
                forward: ForwardPolicy::Disabled,
                // Keep full votes after certification so late conflicting votes become
                // provable evidence (bounded by `view_retention`).
                track_historical_votes: true,
            },
        );
        let vote = votes.register(epoch.get()).await?;
        let cert = certificates.register(epoch.get()).await?;
        let res = resolver.register(epoch.get()).await?;
        let signer = set.is_validator(&self.epochs.me());
        let handle = if self.params.equivocate && signer {
            warn!(%epoch, "TEST MODE: equivocating (signing conflicting notarizes)");
            let (s, r) = vote;
            engine.start(
                (byzantine::Equivocator::new(s, scheme.clone()), r),
                cert,
                res,
            )
        } else {
            engine.start(vote, cert, res)
        };
        info!(
            %epoch,
            participants = set.members.participants.len(),
            power = set.members.total_power(),
            signer,
            "entered epoch"
        );
        Ok((epoch, handle))
    }
}
