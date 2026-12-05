//! Epochs: dynamic validator sets for simplex.
//!
//! Simplex runs over a fixed participant set, so validator-set changes coming from the
//! application (`FinalizeBlock.validator_updates`, e.g. x/staking) are applied at epoch
//! boundaries:
//!
//! - Heights are split into fixed-length epochs ([`FixedEpocher`]).
//! - The participants of epoch `e + 1` are the app's validator set *after executing the last
//!   block of epoch `e`* ([`Driver::validators_at`]). Every node derives the same set because it
//!   executes the same blocks.
//! - The [`Orchestrator`] runs one simplex engine per epoch (each on its own p2p sub-channel). When
//!   the finalizer has executed an epoch's last block, it asks the orchestrator to enter the next
//!   epoch; the old engine is stopped and the new one starts from the boundary block.
//! - Nodes that are not in an epoch's set run that epoch's engine with a verifier-only scheme:
//!   they follow certificates and blocks (full nodes), and start signing as soon as they enter an
//!   epoch that includes them.
//!
//! Simplex weighs participants equally; the app's voting power is used for membership (power > 0)
//! and is passed back to the app in `decided_last_commit`.

use crate::block::{Block, Scheme};
use commonware_abci::Driver;
use commonware_consensus::{
    CertifiableAutomaton, Relay, Reporter,
    marshal::{core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::{
        self, ForwardPolicy, Plan, SkipPolicy,
        elector::RoundRobin,
        types::{Activity, Context},
    },
    types::{Epoch, Epocher, FixedEpocher, Height, ViewDelta},
};
use commonware_cryptography::{
    Digestible as _, Sha256,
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
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

/// Participants of one epoch.
#[derive(Debug)]
pub struct EpochSet {
    /// Sorted participant keys (simplex participant order).
    pub participants: Set<ed25519::PublicKey>,
    /// App voting power, aligned with `participants`.
    pub powers: Vec<i64>,
}

struct EpochEntry {
    scheme: Arc<Scheme>,
    set: Arc<EpochSet>,
}

/// Registry of per-epoch participant sets and signing schemes. Implements the certificate
/// [`Provider`] used by marshal (and by attestation verification).
#[derive(Clone)]
pub struct Epochs {
    inner: Arc<Mutex<HashMap<Epoch, EpochEntry>>>,
    driver: Driver,
    namespace: Arc<Vec<u8>>,
    signer: ed25519::PrivateKey,
    epocher: FixedEpocher,
    offset: i64,
}

impl Epochs {
    pub fn new(
        driver: Driver,
        namespace: Vec<u8>,
        signer: ed25519::PrivateKey,
        epocher: FixedEpocher,
    ) -> Self {
        let offset = driver.genesis().initial_height - 1;
        Self {
            inner: Default::default(),
            driver,
            namespace: Arc::new(namespace),
            signer,
            epocher,
            offset,
        }
    }

    pub fn epocher(&self) -> &FixedEpocher {
        &self.epocher
    }

    /// Consensus height whose post-state defines the participants of `epoch`.
    pub fn boundary(&self, epoch: Epoch) -> Height {
        match epoch.previous() {
            None => Height::zero(),
            Some(prev) => self.epocher.last(prev).expect("epoch covered"),
        }
    }

    pub fn epoch_of(&self, height: Height) -> Epoch {
        self.epocher
            .containing(height)
            .expect("height covered")
            .epoch()
    }

    /// Register `epoch` (idempotent). Fails if the app has not executed the epoch's boundary yet.
    pub fn ensure(&self, epoch: Epoch) -> anyhow::Result<Arc<EpochSet>> {
        if let Some(e) = self.inner.lock().unwrap().get(&epoch) {
            return Ok(e.set.clone());
        }
        let boundary = self.offset + self.boundary(epoch).get() as i64;
        let executed = self.driver.state().height;
        anyhow::ensure!(
            executed >= boundary,
            "epoch {epoch} boundary (height {boundary}) not executed yet (app at {executed})"
        );
        let mut vals = self.driver.validators_at(boundary)?;
        vals.retain(|v| v.power > 0);
        let mut pairs: Vec<(ed25519::PublicKey, i64)> = vals
            .iter()
            .map(|v| {
                use commonware_codec::DecodeExt as _;
                let pk = ed25519::PublicKey::decode(bytes::Bytes::copy_from_slice(&v.public_key))
                    .map_err(|e| anyhow::anyhow!("invalid validator key: {e:?}"))?;
                Ok((pk, v.power))
            })
            .collect::<anyhow::Result<_>>()?;
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        anyhow::ensure!(!pairs.is_empty(), "empty validator set for epoch {epoch}");
        let participants = Set::from_iter_dedup(pairs.iter().map(|(pk, _)| pk.clone()));
        let powers = participants
            .iter()
            .map(|pk| {
                pairs
                    .iter()
                    .find(|(k, _)| k == pk)
                    .map(|(_, p)| *p)
                    .unwrap_or(0)
            })
            .collect();
        let scheme = Scheme::signer(&self.namespace, participants.clone(), self.signer.clone())
            .unwrap_or_else(|| Scheme::verifier(&self.namespace, participants.clone()));
        let set = Arc::new(EpochSet {
            participants,
            powers,
        });
        info!(
            %epoch,
            boundary,
            participants = set.participants.len(),
            member = self.is_member(&set),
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

    fn is_member(&self, set: &EpochSet) -> bool {
        use commonware_cryptography::Signer as _;
        set.participants
            .position(&self.signer.public_key())
            .is_some()
    }
}

impl Provider for Epochs {
    type Scope = Epoch;
    type Scheme = Scheme;

    fn scoped(&self, scope: Epoch) -> Option<Scoped<Scheme>> {
        self.inner
            .lock()
            .unwrap()
            .get(&scope)
            .map(|e| Scoped::scheme(e.scheme.clone()))
    }

    fn scheme(&self, scope: Epoch) -> Option<Arc<Scheme>> {
        self.inner
            .lock()
            .unwrap()
            .get(&scope)
            .map(|e| e.scheme.clone())
    }
}

/// Simplex timing parameters shared by every epoch's engine.
#[derive(Clone)]
pub struct SimplexParams {
    pub block_time: Duration,
    pub mailbox_size: std::num::NonZeroUsize,
    pub io_buffer: std::num::NonZeroUsize,
    pub page_cache: CacheRef,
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
    pub params: SimplexParams,
    /// Non-validator peers (full nodes / future validators) tracked as secondary peers.
    pub observers: Set<ed25519::PublicKey>,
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

            let mut active = match self
                .enter(start, &mut vote_mux, &mut cert_mux, &mut resolver_mux)
                .await
            {
                Ok(a) => a,
                Err(err) => {
                    error!(?err, %start, "failed to enter start epoch");
                    return;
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
        let last = self.epochs.epocher().last(ours).expect("epoch covered");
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
            TrackedPeers::new(set.participants.clone(), self.observers.clone()),
        );

        // The epoch's root is the last block of the previous epoch (or genesis).
        let boundary = self.epochs.boundary(epoch);
        let floor = if boundary.is_zero() {
            self.genesis
        } else {
            self.marshal
                .get_block(boundary)
                .await
                .ok_or_else(|| anyhow::anyhow!("boundary block {boundary} unavailable"))?
                .digest()
        };

        let block_time = self.params.block_time;
        let engine = simplex::Engine::new(
            self.context.child("simplex").with_attribute("epoch", epoch),
            simplex::Config {
                scheme: scheme.as_ref().clone(),
                elector: RoundRobin::<Sha256>::default(),
                blocker: self.oracle.clone(),
                automaton: self.application.clone(),
                relay: self.application.clone(),
                reporter: self.application.clone(),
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
                track_historical_votes: false,
            },
        );
        let vote = votes.register(epoch.get()).await?;
        let cert = certificates.register(epoch.get()).await?;
        let res = resolver.register(epoch.get()).await?;
        let handle = engine.start(vote, cert, res);
        info!(
            %epoch,
            participants = set.participants.len(),
            signer = self.epochs_member(&set),
            "entered epoch"
        );
        Ok((epoch, handle))
    }

    fn epochs_member(&self, set: &EpochSet) -> bool {
        self.epochs.is_member(set)
    }
}
