//! One epoch's Multimmit instance: committee, marshal (with body broadcast and backfill) and the
//! consensus engine, on per-epoch sub-channels of the node's p2p channels.

use crate::{
    app::{App, Producer},
    body::Limits,
    committee::{self, Committee},
    config::key_bytes,
    executor,
    shared::Shared,
};
use commonware_consensus::multimmit::{
    self, Engine, Planes,
    marshal::{
        Config as MarshalConfig, Limits as MarshalLimits, SchemeVerifier, ServiceHandle,
        open as open_marshal,
    },
};
use commonware_cryptography::{Sha256, Signer as _, ed25519};
use commonware_p2p::{
    Manager as _, Receiver, Sender, authenticated::discovery, utils::mux::MuxHandle,
};
use commonware_parallel::Rayon;
use commonware_runtime::{
    Handle, Supervisor as _,
    buffer::paged::{self, CacheRef},
    tokio as cw_tokio,
};
use commonware_utils::{NZDuration, NZUsize, ordered::Set};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use tracing::info;

const MAILBOX_SIZE: NonZeroUsize = NZUsize!(1_024);

/// Largest marshal backfill response: two blocks (the default of 16 would make every p2p
/// connection reserve 16 blocks of buffer).
pub fn max_response_bytes(limits: &Limits) -> usize {
    2 * (limits.max_body_bytes() + 512) + 64
}

/// Muxed p2p channels; each epoch registers sub-channel `epoch` on every one.
pub struct Muxes<S: Sender> {
    pub data: MuxHandle<S>,
    pub consensus: MuxHandle<S>,
    pub certificates: MuxHandle<S>,
    pub engine_resolver: MuxHandle<S>,
    pub marshal_resolver: MuxHandle<S>,
    pub marshal_broadcast: MuxHandle<S>,
}

/// Node-wide resources every instance uses.
pub struct NodeCtx {
    pub shared: Shared,
    pub node_key: ed25519::PrivateKey,
    pub consensus_key: ed25519::PrivateKey,
    pub oracle: discovery::Oracle<ed25519::PublicKey>,
    pub strategy: Rayon,
    pub critical: Rayon,
    pub executor: executor::Handle,
    pub producer: Arc<Mutex<Producer>>,
    pub limits: Limits,
    pub max_body_tx_bytes: usize,
}

pub struct Instance {
    engine: multimmit::Running<commonware_cryptography::sha256::Digest>,
    marshal: ServiceHandle,
    services: Vec<Handle<()>>,
}

impl Instance {
    pub fn abort(mut self) {
        self.engine.abort();
        self.marshal.abort();
        for h in self.services.drain(..) {
            h.abort();
        }
    }
}

/// Peers allowed to connect during `epoch`: participants and observers.
pub fn peers(committee: &Committee) -> Set<ed25519::PublicKey> {
    Set::from_iter_dedup(
        committee
            .members
            .participants
            .iter()
            .cloned()
            .chain(committee.members.observers.iter().cloned()),
    )
}

pub async fn start<S>(
    context: &cw_tokio::Context,
    node: &mut NodeCtx,
    muxes: &mut Muxes<S>,
    epoch: u64,
) -> anyhow::Result<Instance>
where
    S: Sender<PublicKey = ed25519::PublicKey>,
{
    let shared = node.shared.clone();
    let config = shared
        .config(epoch)
        .ok_or_else(|| anyhow::anyhow!("configuration of epoch {epoch} unknown"))?;
    let committee = Committee::new(
        &shared.chain_id(),
        &shared.driver.genesis().file_hash,
        epoch,
        &config,
        &node.node_key.public_key(),
        &node.consensus_key,
    )?;
    node.oracle.track(epoch, peers(&committee));
    info!(
        epoch,
        participants = committee.members.participants.len(),
        observers = committee.members.observers.len(),
        me = ?committee.me,
        chain = ?committee.my_chain(),
        consensus_keys = ?committee.members.consensus.iter().map(hex::encode).collect::<Vec<_>>().len(),
        "starting epoch instance"
    );
    let _ = key_bytes;

    let sub = epoch;
    let data = muxes.data.register(sub).await?;
    let consensus = muxes.consensus.register(sub).await?;
    let certificates = muxes.certificates.register(sub).await?;
    let engine_resolver = muxes.engine_resolver.register(sub).await?;
    let marshal_resolver = muxes.marshal_resolver.register(sub).await?;
    let marshal_broadcast = muxes.marshal_broadcast.register(sub).await?;
    let ctx = context.child("epoch").with_attribute("epoch", epoch);

    // Marshal: body broadcast, body backfill, ordered delivery to the executor.
    let limits = node.limits;
    let (broadcast_engine, buffer) = commonware_broadcast::buffered::Engine::new(
        ctx.child("body_broadcast"),
        commonware_broadcast::buffered::Config {
            public_key: node.node_key.public_key(),
            mailbox_size: MAILBOX_SIZE,
            deque_size: 1_024,
            priority: false,
            codec_config: limits,
            peer_provider: node.oracle.clone(),
            blocker: node.oracle.clone(),
            strategy: node.strategy.clone(),
        },
    );
    let broadcast = broadcast_engine.start(marshal_broadcast);
    let marshal_limits =
        MarshalLimits::for_block_bytes(NonZeroUsize::new(limits.max_body_bytes() + 512).unwrap());
    let prefix = format!("abci_multimmit_e{epoch}");
    let mcfg = MarshalConfig::new(
        committee.protocol.genesis().clone(),
        prefix.clone(),
        CacheRef::new(paged::page_size(16_384), NZUsize!(256)),
        committee.codec(),
        limits,
    )
    .with_limits(MarshalLimits {
        max_pending_acks: NZUsize!(4_096),
        max_response_bytes: NonZeroUsize::new(max_response_bytes(&limits)).unwrap(),
        ..marshal_limits
    })
    .with_payments(committee.protocol.parameters());
    let (mut service, bridge) = open_marshal(ctx.child("marshal"), mcfg, buffer)
        .await
        .map_err(|e| anyhow::anyhow!("marshal storage: {e:?}"))?;
    let (resolver_engine, resolver_mailbox) = commonware_resolver::p2p::Engine::new(
        ctx.child("body_resolver"),
        commonware_resolver::p2p::Config {
            peer_provider: node.oracle.clone(),
            blocker: node.oracle.clone(),
            consumer: bridge.clone(),
            producer: bridge,
            mailbox_size: MAILBOX_SIZE,
            me: Some(node.node_key.public_key()),
            fetch_timeout: NZDuration!(Duration::from_secs(2)),
            fetch_retry_delay: Duration::from_millis(100),
            priority_requests: true,
            priority_responses: true,
        },
    );
    let resolver = resolver_engine.start(marshal_resolver);
    let relay = service.relay(committee.my_chain());
    let verifier = SchemeVerifier::new(
        ctx.child("marshal_verifier"),
        committee.verifier.clone(),
        node.strategy.clone(),
    );
    let (marshal, marshal_handle) =
        service.start(resolver_mailbox, verifier, node.executor.reporter(epoch));

    // Consensus.
    let block_time = Duration::from_millis(shared.chain.block_time_ms);
    let application = App::new(
        shared.clone(),
        marshal.clone(),
        epoch,
        committee.chains(),
        block_time,
        limits.max_txs,
        node.max_body_tx_bytes,
        node.producer.clone(),
    );
    let engine = Engine::open(
        ctx.child("engine"),
        multimmit::Config::<Sha256, _, _, _, _, _, _, _> {
            scheme: committee.scheme.clone(),
            genesis: committee.protocol.genesis().clone(),
            tuning: committee::tuning(block_time + Duration::from_secs(2), block_time / 4),
            automaton: application,
            relay,
            // Marshal orders and delivers; the light reporter records L-QCs for light proofs.
            reporter: commonware_consensus::Reporters::from((
                marshal,
                crate::light::LightReporter::new(
                    shared.clone(),
                    committee.codec(),
                    committee.members.consensus.clone(),
                    committee.protocol.parameters().namespace(),
                ),
            )),
            strategy: node.strategy.clone(),
            critical_strategy: node.critical.clone(),
            blocker: node.oracle.clone(),
            partition_prefix: prefix,
            page_cache: CacheRef::new(paged::page_size(16_384), NZUsize!(2)),
            mailbox_size: MAILBOX_SIZE,
        },
    )
    .await
    .map_err(|e| anyhow::anyhow!("engine: {e:?}"))?;
    let mut running = engine.start(Planes {
        data,
        consensus,
        certificates,
        resolver: engine_resolver,
    });
    running
        .ready()
        .await
        .map_err(|e| anyhow::anyhow!("engine not ready: {e:?}"))?;
    info!(epoch, "epoch instance running");
    Ok(Instance {
        engine: running,
        marshal: marshal_handle,
        services: vec![broadcast, resolver],
    })
}

#[allow(dead_code)]
fn _assert_receiver<R: Receiver>() {}
