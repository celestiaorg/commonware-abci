//! State sync: join a running chain from an application snapshot instead of replaying from
//! genesis.
//!
//! Every node serves a small request/response protocol on a dedicated p2p channel: finalized
//! blocks (with their finalization if stored), the latest finalized tip, epoch transition
//! certificates, its own signature on a transition statement, the application's snapshots
//! (`ListSnapshots`) and snapshot chunks (`LoadSnapshotChunk`).
//!
//! A new node with an empty application:
//!
//! 1. Starts from the genesis validator set, derived from genesis.json (no trusted hash needed;
//!    `--state-sync-trust <height>:<hash>` optionally starts from a trusted block instead).
//! 2. Hops forward epoch by epoch with [`Transition`] certificates: each is signed by more than
//!    2/3 of the previous epoch's stake and certifies the next epoch's configuration and the app
//!    hash at the boundary.
//! 3. Verifies the peer's latest finalized tip `F` with its epoch's configuration and downloads
//!    the blocks between a snapshot height `H` and `F` (authenticated by the hash chain).
//!    Snapshots are taken exactly at epoch boundaries (`snapshot-interval = epoch_length`), so
//!    the boundary's transition certifies the snapshot's block, app hash, validators and registry.
//! 4. Restores the snapshot through ABCI (`OfferSnapshot` / `ApplySnapshotChunk`), checks the app
//!    hash, executes `H+1..=F` and starts marshal from `F` (`Start::Floor`).
//!
//! Like any proof-of-stake light client following validator sets from genesis, this trusts that
//! old validators do not collude after unbonding (long-range attacks); a trusted recent block
//! hash removes that assumption.

use crate::{
    application::{RegistryState, Shared, digest_bytes},
    block::{Block, MAX_VALIDATORS, Scheme},
    config::Key,
    transition::{Transition, has_quorum},
};
use bytes::{BufMut, Bytes};
use commonware_abci::{Driver, proto::abci as pb};
use commonware_codec::{
    Buf, Decode as _, DecodeExt as _, Encode as _, EncodeSize, Error, RangeCfg, Read, ReadExt,
    Write, varint::UInt,
};
use commonware_consensus::{
    Heightable as _,
    marshal::{core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::types::Finalization,
    types::{Epoch, Height},
};
use commonware_cryptography::{
    Digested, Digestible as _, certificate::Provider as _, ed25519, sha256::Digest,
};
use commonware_p2p::{Receiver, Recipients, Sender};
use commonware_parallel::Sequential;
use rand_core::CryptoRng;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::oneshot;
use tracing::{debug, info, warn};

/// Largest snapshot chunk served (the SDK uses 10 MB chunks).
pub const MAX_CHUNK: usize = 16 * 1024 * 1024;
const MAX_SNAPSHOTS: usize = 16;
const MAX_METADATA: usize = 1024 * 1024;
const FLOOR_KEY: &str = "simplex/floor";
const MAX_TRANSITIONS: usize = 32;

type Fin = Finalization<Scheme, Digest>;

#[derive(Clone, Debug)]
pub enum Request {
    Tip,
    Block(u64),
    Snapshots,
    Chunk {
        height: u64,
        format: u32,
        index: u32,
    },
    /// The responder's signature on its transition statement for an epoch.
    TransitionVote(u64),
    /// Stored transition certificates from an epoch on.
    Transitions(u64),
}

#[derive(Clone, Debug)]
pub struct SnapshotInfo {
    pub height: u64,
    pub format: u32,
    pub chunks: u32,
    pub hash: Bytes,
    pub metadata: Bytes,
}

#[derive(Clone, Debug)]
pub enum Response {
    Tip(Option<(Block, Fin)>),
    Block(Option<Block>, Option<Fin>),
    Snapshots(Vec<SnapshotInfo>),
    Chunk(Option<Bytes>),
    TransitionVote(Option<(Key, ed25519::Signature)>),
    Transitions(Vec<Transition>),
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
enum Message {
    Request(u64, Request),
    Response(u64, Response),
}

impl Write for SnapshotInfo {
    fn write(&self, buf: &mut impl BufMut) {
        UInt(self.height).write(buf);
        UInt(self.format).write(buf);
        UInt(self.chunks).write(buf);
        self.hash.write(buf);
        self.metadata.write(buf);
    }
}

impl EncodeSize for SnapshotInfo {
    fn encode_size(&self) -> usize {
        UInt(self.height).encode_size()
            + UInt(self.format).encode_size()
            + UInt(self.chunks).encode_size()
            + self.hash.encode_size()
            + self.metadata.encode_size()
    }
}

impl Read for SnapshotInfo {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        Ok(Self {
            height: UInt::read(buf)?.into(),
            format: UInt::read(buf)?.into(),
            chunks: UInt::read(buf)?.into(),
            hash: Bytes::read_cfg(buf, &RangeCfg::new(0..=64))?,
            metadata: Bytes::read_cfg(buf, &RangeCfg::new(0..=MAX_METADATA))?,
        })
    }
}

impl Write for Message {
    fn write(&self, buf: &mut impl BufMut) {
        match self {
            Self::Request(id, r) => {
                0u8.write(buf);
                UInt(*id).write(buf);
                match r {
                    Request::Tip => 0u8.write(buf),
                    Request::Block(h) => {
                        1u8.write(buf);
                        UInt(*h).write(buf);
                    }
                    Request::Snapshots => 2u8.write(buf),
                    Request::Chunk {
                        height,
                        format,
                        index,
                    } => {
                        3u8.write(buf);
                        UInt(*height).write(buf);
                        UInt(*format).write(buf);
                        UInt(*index).write(buf);
                    }
                    Request::TransitionVote(e) => {
                        4u8.write(buf);
                        UInt(*e).write(buf);
                    }
                    Request::Transitions(e) => {
                        5u8.write(buf);
                        UInt(*e).write(buf);
                    }
                }
            }
            Self::Response(id, r) => {
                1u8.write(buf);
                UInt(*id).write(buf);
                match r {
                    Response::Tip(t) => {
                        0u8.write(buf);
                        t.write(buf);
                    }
                    Response::Block(b, f) => {
                        1u8.write(buf);
                        b.write(buf);
                        f.write(buf);
                    }
                    Response::Snapshots(s) => {
                        2u8.write(buf);
                        s.write(buf);
                    }
                    Response::Chunk(c) => {
                        3u8.write(buf);
                        c.write(buf);
                    }
                    Response::TransitionVote(v) => {
                        4u8.write(buf);
                        v.write(buf);
                    }
                    Response::Transitions(t) => {
                        5u8.write(buf);
                        t.write(buf);
                    }
                }
            }
        }
    }
}

impl EncodeSize for Message {
    fn encode_size(&self) -> usize {
        let mut b = Vec::new();
        self.write(&mut b);
        b.len()
    }
}

impl Read for Message {
    type Cfg = ();
    fn read_cfg(buf: &mut impl Buf, _: &()) -> Result<Self, Error> {
        let kind = u8::read(buf)?;
        let id: u64 = UInt::read(buf)?.into();
        let tag = u8::read(buf)?;
        match (kind, tag) {
            (0, 0) => Ok(Self::Request(id, Request::Tip)),
            (0, 1) => Ok(Self::Request(id, Request::Block(UInt::read(buf)?.into()))),
            (0, 2) => Ok(Self::Request(id, Request::Snapshots)),
            (0, 3) => Ok(Self::Request(
                id,
                Request::Chunk {
                    height: UInt::read(buf)?.into(),
                    format: UInt::read(buf)?.into(),
                    index: UInt::read(buf)?.into(),
                },
            )),
            (0, 4) => Ok(Self::Request(
                id,
                Request::TransitionVote(UInt::read(buf)?.into()),
            )),
            (0, 5) => Ok(Self::Request(
                id,
                Request::Transitions(UInt::read(buf)?.into()),
            )),
            (1, 4) => Ok(Self::Response(
                id,
                Response::TransitionVote(Option::<(Key, ed25519::Signature)>::read_cfg(
                    buf,
                    &((), ()),
                )?),
            )),
            (1, 5) => Ok(Self::Response(
                id,
                Response::Transitions(Vec::<Transition>::read_cfg(
                    buf,
                    &(RangeCfg::new(0..=MAX_TRANSITIONS), ()),
                )?),
            )),
            (1, 0) => Ok(Self::Response(
                id,
                Response::Tip(Option::<(Block, Fin)>::read_cfg(
                    buf,
                    &((), MAX_VALIDATORS),
                )?),
            )),
            (1, 1) => Ok(Self::Response(
                id,
                Response::Block(
                    Option::<Block>::read_cfg(buf, &())?,
                    Option::<Fin>::read_cfg(buf, &MAX_VALIDATORS)?,
                ),
            )),
            (1, 2) => Ok(Self::Response(
                id,
                Response::Snapshots(Vec::<SnapshotInfo>::read_cfg(
                    buf,
                    &(RangeCfg::new(0..=MAX_SNAPSHOTS), ()),
                )?),
            )),
            (1, 3) => Ok(Self::Response(
                id,
                Response::Chunk(Option::<Bytes>::read_cfg(
                    buf,
                    &RangeCfg::new(0..=MAX_CHUNK),
                )?),
            )),
            (k, _) => Err(Error::InvalidEnum(k)),
        }
    }
}

/// Client side of the sync protocol (the server runs in the same task).
#[derive(Clone)]
pub struct SyncClient<S> {
    sender: S,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>,
    next: Arc<AtomicU64>,
}

pub type MarshalCell = Arc<OnceLock<MarshalMailbox<Scheme, Standard<Block>>>>;

/// Start serving sync requests and return a client.
pub fn start<S, R>(
    shared: Shared,
    marshal: MarshalCell,
    (sender, mut receiver): (S, R),
) -> SyncClient<S>
where
    S: Sender<PublicKey = ed25519::PublicKey>,
    R: Receiver<PublicKey = ed25519::PublicKey>,
{
    let client = SyncClient {
        sender: sender.clone(),
        pending: Default::default(),
        next: Arc::new(AtomicU64::new(1)),
    };
    let pending = client.pending.clone();
    tokio::spawn(async move {
        loop {
            let (peer, msg) = match receiver.recv().await {
                Ok(m) => m,
                Err(err) => {
                    warn!(?err, "sync receiver closed");
                    return;
                }
            };
            let Ok(msg) = Message::decode(Bytes::copy_from_slice(msg.as_ref())) else {
                debug!(?peer, "invalid sync message");
                continue;
            };
            match msg {
                Message::Response(id, res) => {
                    if let Some(tx) = pending.lock().unwrap().remove(&id) {
                        let _ = tx.send(res);
                    }
                }
                Message::Request(id, req) => {
                    let shared = shared.clone();
                    let marshal = marshal.clone();
                    let mut sender = sender.clone();
                    tokio::spawn(async move {
                        let res = serve(&shared, &marshal, req).await;
                        let msg = Message::Response(id, res).encode();
                        let _ = sender.send(Recipients::One(peer), msg, false);
                    });
                }
            }
        }
    });
    client
}

async fn serve(shared: &Shared, marshal: &MarshalCell, req: Request) -> Response {
    let driver = &shared.driver;
    match req {
        Request::TransitionVote(e) => {
            Response::TransitionVote(shared.epochs.transition_vote(Epoch::new(e)))
        }
        Request::Transitions(from) => Response::Transitions(
            (from..from.saturating_add(MAX_TRANSITIONS as u64))
                .map_while(|e| shared.epochs.transition(Epoch::new(e)))
                .collect(),
        ),
        Request::Tip => {
            let Some(m) = marshal.get() else {
                return Response::Tip(None);
            };
            let Some(processed) = m.get_processed().await else {
                return Response::Tip(None);
            };
            let top = processed.height().get();
            for h in (top.saturating_sub(32)..=top).rev() {
                if let (Some(f), Some(b)) = (
                    m.get_finalization(Height::new(h)).await,
                    m.get_block(Height::new(h)).await,
                ) {
                    return Response::Tip(Some((b.inner().clone(), f)));
                }
            }
            Response::Tip(None)
        }
        Request::Block(h) => {
            let Some(m) = marshal.get() else {
                return Response::Block(None, None);
            };
            let b = m.get_block(Height::new(h)).await.map(|b| b.inner().clone());
            let f = m.get_finalization(Height::new(h)).await;
            Response::Block(b, f)
        }
        Request::Snapshots => {
            let list = driver.list_snapshots().await.unwrap_or_default();
            Response::Snapshots(
                list.into_iter()
                    .rev()
                    .take(MAX_SNAPSHOTS)
                    .map(|s| SnapshotInfo {
                        height: s.height,
                        format: s.format,
                        chunks: s.chunks,
                        hash: s.hash,
                        metadata: s.metadata,
                    })
                    .collect(),
            )
        }
        Request::Chunk {
            height,
            format,
            index,
        } => Response::Chunk(
            driver
                .load_snapshot_chunk(height, format, index)
                .await
                .ok()
                .filter(|c| !c.is_empty() && c.len() <= MAX_CHUNK),
        ),
    }
}

impl<S: Sender<PublicKey = ed25519::PublicKey>> SyncClient<S> {
    pub async fn request(
        &self,
        peer: &ed25519::PublicKey,
        req: Request,
        timeout: Duration,
    ) -> anyhow::Result<Response> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        let mut sender = self.sender.clone();
        let sent = sender.send(
            Recipients::One(peer.clone()),
            Message::Request(id, req).encode(),
            false,
        );
        if sent.is_empty() {
            self.pending.lock().unwrap().remove(&id);
            anyhow::bail!("peer not connected");
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => Ok(res),
            _ => {
                self.pending.lock().unwrap().remove(&id);
                anyhow::bail!("request timed out")
            }
        }
    }

    /// Ask peers in turn until one answers `f` with `Some`.
    async fn ask<T>(
        &self,
        peers: &[ed25519::PublicKey],
        req: Request,
        what: &str,
        mut f: impl FnMut(Response) -> Option<T>,
    ) -> anyhow::Result<T> {
        for attempt in 0..60 {
            for peer in peers {
                match self
                    .request(peer, req.clone(), Duration::from_secs(10))
                    .await
                {
                    Ok(res) => {
                        if let Some(v) = f(res) {
                            return Ok(v);
                        }
                    }
                    Err(err) => debug!(?err, ?peer, what, "sync request failed"),
                }
            }
            if attempt % 10 == 9 {
                info!(what, "still waiting for sync peers");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        anyhow::bail!("no peer could serve {what}")
    }

    async fn block(
        &self,
        peers: &[ed25519::PublicKey],
        height: Height,
    ) -> anyhow::Result<(Digested<Block>, Option<Fin>)> {
        self.ask(peers, Request::Block(height.get()), "block", |r| match r {
            Response::Block(Some(b), f) if b.height == height => {
                let d = b.digest();
                Some((Digested::precomputed(b, d), f))
            }
            _ => None,
        })
        .await
    }
}

/// Result of state sync.
pub struct Synced {
    /// Blocks `H+1..=F` to execute after the snapshot restore.
    pub blocks: Vec<Digested<Block>>,
    /// Snapshot height `H` (consensus height).
    pub snapshot_height: Height,
}

pub fn saved_floor(driver: &Driver) -> Option<Fin> {
    let b = driver.get_meta(FLOOR_KEY)?;
    Fin::decode_cfg(Bytes::from(b), &MAX_VALIDATORS).ok()
}

// ---------------------------------------------------------------------------------------------
// Transition certificates
// ---------------------------------------------------------------------------------------------

/// Assemble transition certificates: once a validator of the current epoch has executed the
/// previous epoch's last block, it collects the outgoing validators' signed statements until
/// they hold more than 2/3 of the outgoing stake, so that it can propose the epoch's first block.
pub fn start_transition_collector<S>(client: SyncClient<S>, shared: Shared)
where
    S: Sender<PublicKey = ed25519::PublicKey>,
{
    tokio::spawn(async move {
        let epochs = &shared.epochs;
        let driver = &shared.driver;
        let offset = driver.genesis().initial_height - 1;
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let executed = driver.state().height - offset;
            if executed < 0 || driver.awaiting_restore() {
                continue;
            }
            let epoch = epochs.epoch_of(Height::new(executed as u64 + 1));
            let Some(prev_epoch) = epoch.previous() else {
                continue;
            };
            if epochs.transition(epoch).is_some()
                || !epochs
                    .set(epoch)
                    .is_some_and(|s| s.is_validator(&epochs.me()))
            {
                continue;
            }
            let (Some(statement), Some(prev), Some(config)) = (
                epochs.statement(epoch),
                epochs.config(prev_epoch),
                epochs.config(epoch),
            ) else {
                continue;
            };
            let Ok(members) = prev.members() else {
                continue;
            };
            let chain_id = epochs.chain_id().to_string();
            let total: u64 = members.total_power();
            let mut sigs: BTreeMap<Key, ed25519::Signature> = BTreeMap::new();
            if let Some((k, s)) = epochs.transition_vote(epoch) {
                sigs.insert(k, s);
            }
            let started = tokio::time::Instant::now();
            loop {
                let signed: u64 = members
                    .consensus
                    .iter()
                    .zip(&members.powers)
                    .filter(|(k, _)| sigs.contains_key(*k))
                    .map(|(_, p)| p)
                    .sum();
                if has_quorum(signed, total) {
                    let t = Transition {
                        epoch: statement.epoch,
                        height: statement.height,
                        block: statement.block,
                        app_hash: statement.app_hash.clone(),
                        config: config.clone(),
                        signatures: sigs.iter().map(|(k, s)| (*k, s.clone())).collect(),
                    };
                    debug_assert!(t.verify(&chain_id, &prev));
                    if let Err(err) = epochs.store_transition(&t) {
                        warn!(?err, "failed to store transition");
                    }
                    info!(
                        %epoch,
                        signers = sigs.len(),
                        signed,
                        total,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "assembled transition certificate"
                    );
                    break;
                }
                if epochs.transition(epoch).is_some()
                    || epochs.epoch_of(Height::new((driver.state().height - offset) as u64 + 1))
                        != epoch
                {
                    break;
                }
                let missing: Vec<_> = members
                    .participants
                    .iter()
                    .zip(&members.consensus)
                    .filter(|(_, k)| !sigs.contains_key(*k))
                    .map(|(n, k)| (n.clone(), *k))
                    .collect();
                let responses = futures::future::join_all(missing.iter().map(|(node, _)| {
                    client.request(
                        node,
                        Request::TransitionVote(epoch.get()),
                        Duration::from_secs(2),
                    )
                }))
                .await;
                for ((_, expected), res) in missing.iter().zip(responses) {
                    if let Ok(Response::TransitionVote(Some((k, s)))) = res
                        && k == *expected
                        && statement.verify(&chain_id, &k, &s)
                    {
                        sigs.insert(k, s);
                    }
                }
                if started.elapsed() > Duration::from_secs(10)
                    && sigs.len() < members.consensus.len()
                {
                    debug!(%epoch, have = sigs.len(), "still collecting transition signatures");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    });
}

impl<S: Sender<PublicKey = ed25519::PublicKey>> SyncClient<S> {
    /// Transition certificates from `from` on, from the first peer that has any.
    async fn transitions(
        &self,
        peers: &[ed25519::PublicKey],
        from: Epoch,
    ) -> anyhow::Result<Vec<Transition>> {
        for _ in 0..30 {
            let mut answered = false;
            for peer in peers {
                match self
                    .request(
                        peer,
                        Request::Transitions(from.get()),
                        Duration::from_secs(10),
                    )
                    .await
                {
                    Ok(Response::Transitions(list)) => {
                        answered = true;
                        if list.first().is_some_and(|t| t.epoch == from.get()) {
                            return Ok(list);
                        }
                    }
                    Ok(_) => {}
                    Err(err) => debug!(?err, ?peer, "transition request failed"),
                }
            }
            if answered {
                return Ok(Vec::new());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        anyhow::bail!("no peer answered transition requests")
    }
}

// ---------------------------------------------------------------------------------------------
// State sync
// ---------------------------------------------------------------------------------------------

/// Run state sync (see module docs). `trust` optionally starts from a trusted block
/// (`<abci height>, <block hash>`) instead of the genesis validator set.
pub async fn state_sync<S, R>(
    client: &SyncClient<S>,
    peers: &[ed25519::PublicKey],
    shared: &Shared,
    rng: &mut R,
    trust: Option<(i64, [u8; 32])>,
) -> anyhow::Result<Synced>
where
    S: Sender<PublicKey = ed25519::PublicKey>,
    R: CryptoRng,
{
    let driver = &shared.driver;
    let epochs = &shared.epochs;
    let chain_id = driver.chain_id().to_string();
    let offset = driver.genesis().initial_height - 1;
    let len = epochs.chain.epoch_length;

    // 1. Trust root: the genesis validator set, or a trusted block's epoch configuration.
    let mut epoch = match trust {
        Some((trust_height, trust_hash))
            if trust_height - offset > epochs.last(Epoch::zero()).get() as i64 =>
        {
            let t = Height::new((trust_height - offset) as u64);
            let (trusted, _) = client.block(peers, t).await?;
            anyhow::ensure!(
                digest_bytes(&trusted.digest()) == trust_hash,
                "trusted block hash mismatch at height {trust_height}"
            );
            let epoch = epochs.epoch_of(t);
            let mut cursor = trusted;
            while cursor.height() > epochs.first(epoch) {
                let (parent, _) = client
                    .block(peers, cursor.height().previous().unwrap())
                    .await?;
                anyhow::ensure!(
                    parent.digest() == cursor.inner().parent,
                    "broken hash chain"
                );
                cursor = parent;
            }
            let t = cursor
                .inner()
                .transition
                .clone()
                .ok_or_else(|| anyhow::anyhow!("epoch start block has no transition"))?;
            epochs.store_config(epoch, &t.config)?;
            epochs.store_boundary(epoch, t.block)?;
            epochs.store_transition(&t)?;
            info!(%epoch, trust_height, "state sync: trust root is a trusted block");
            epoch
        }
        _ => {
            let config = epochs.chain.genesis_config(driver.genesis())?;
            info!(
                validators = config.validators.len(),
                "state sync: trust root is the genesis validator set"
            );
            epochs.store_config(Epoch::zero(), &config)?;
            Epoch::zero()
        }
    };

    // 2. Hop forward: each transition is signed by > 2/3 of the previous epoch's stake.
    loop {
        let batch = client.transitions(peers, epoch.next()).await?;
        if batch.is_empty() {
            break;
        }
        for t in batch {
            if t.epoch != epoch.next().get() {
                break;
            }
            let prev = epochs
                .config(epoch)
                .ok_or_else(|| anyhow::anyhow!("config of epoch {epoch} unknown"))?;
            anyhow::ensure!(
                t.height == epochs.last(epoch).get() && t.verify(&chain_id, &prev),
                "invalid transition certificate for epoch {}",
                t.epoch
            );
            epoch = epoch.next();
            epochs.store_config(epoch, &t.config)?;
            epochs.store_boundary(epoch, t.block)?;
            epochs.store_transition(&t)?;
            debug!(%epoch, validators = t.config.validators.len(), "state sync: verified epoch transition");
        }
    }
    info!(%epoch, "state sync: verified epoch transitions");

    // 3. Verified tip.
    let (tip, floor) = client
        .ask(peers, Request::Tip, "tip", |r| match r {
            Response::Tip(Some((b, f))) => Some((b, f)),
            _ => None,
        })
        .await?;
    let tip_epoch = epochs.epoch_of(tip.height);
    anyhow::ensure!(
        tip_epoch <= epoch,
        "peer tip is beyond the verified epochs (retry)"
    );
    let scheme = epochs
        .scheme(tip_epoch)
        .ok_or_else(|| anyhow::anyhow!("no scheme for epoch {tip_epoch}"))?;
    anyhow::ensure!(
        floor.proposal.payload == tip.digest() && floor.verify(rng, scheme.as_ref(), &Sequential),
        "invalid tip finalization"
    );
    let f = tip.height;
    info!(height = f.get() as i64 + offset, %tip_epoch, "state sync: verified tip");

    // 4. A snapshot at the end of an epoch whose transition we verified.
    let snapshots = client
        .ask(peers, Request::Snapshots, "snapshots", |r| match r {
            Response::Snapshots(s) if !s.is_empty() => Some(s),
            _ => None,
        })
        .await?;
    let usable = |s: &SnapshotInfo| -> Option<Transition> {
        let h = s.height as i64 - offset;
        if h <= 0 || !(s.height).is_multiple_of(len) || h as u64 >= f.get() {
            return None;
        }
        let h = Height::new(h as u64);
        let e = epochs.epoch_of(h);
        (epochs.last(e) == h)
            .then(|| epochs.transition(e.next()))
            .flatten()
    };
    let (snapshot, transition) = snapshots
        .into_iter()
        .filter_map(|s| usable(&s).map(|t| (s, t)))
        .max_by_key(|(s, _)| s.height)
        .ok_or_else(|| anyhow::anyhow!("no usable snapshot (need one at an epoch boundary)"))?;
    let h = Height::new(snapshot.height - offset as u64);

    // 5. Blocks H..=F via the hash chain from the verified tip; H is certified by the transition.
    let mut blocks = vec![Digested::precomputed(tip.clone(), tip.digest())];
    while blocks.last().unwrap().height() > h {
        let child = blocks.last().unwrap();
        let (parent, _) = client
            .block(peers, child.height().previous().unwrap())
            .await?;
        anyhow::ensure!(parent.digest() == child.inner().parent, "broken hash chain");
        blocks.push(parent);
    }
    blocks.reverse();
    let snap_block = blocks.remove(0);
    anyhow::ensure!(
        snap_block.digest() == transition.block,
        "snapshot block is not the certified epoch boundary"
    );

    // 6. Restore and check the app hash certified by the outgoing validators.
    info!(
        height = snapshot.height,
        format = snapshot.format,
        chunks = snapshot.chunks,
        "state sync: restoring snapshot"
    );
    let result = driver
        .offer_snapshot(
            pb::Snapshot {
                height: snapshot.height,
                format: snapshot.format,
                chunks: snapshot.chunks,
                hash: snapshot.hash.clone(),
                metadata: snapshot.metadata.clone(),
            },
            transition.app_hash.clone(),
        )
        .await?;
    anyhow::ensure!(
        result == 1,
        "application rejected snapshot (result {result})"
    );
    for index in 0..snapshot.chunks {
        let chunk = client
            .ask(
                peers,
                Request::Chunk {
                    height: snapshot.height,
                    format: snapshot.format,
                    index,
                },
                "snapshot chunk",
                |r| match r {
                    Response::Chunk(Some(c)) => Some(c),
                    _ => None,
                },
            )
            .await?;
        let res = driver
            .apply_snapshot_chunk(index, chunk, String::new())
            .await?;
        anyhow::ensure!(
            res.result == 1,
            "chunk {index} rejected (result {})",
            res.result
        );
        debug!(index, "applied snapshot chunk");
    }
    let sb = snap_block.inner();
    let app_hash = driver
        .complete_restore(
            snapshot.height as i64,
            digest_bytes(&snap_block.digest()),
            digest_bytes(&sb.parent),
            sb.timestamp,
            sb.proposer,
            transition.config.app_validators(),
        )
        .await?;
    anyhow::ensure!(
        transition.app_hash == app_hash,
        "restored app hash does not match the transition certificate"
    );
    info!("state sync: restored app hash matches the transition certificate");

    // The registry after H is the one certified for the next epoch.
    {
        let mut state = shared.registry.lock().unwrap();
        *state = RegistryState {
            height: h.get(),
            registry: transition.config.registry.clone(),
        };
        state.persist(driver)?;
    }
    driver.put_meta(FLOOR_KEY, &floor.encode())?;

    Ok(Synced {
        blocks,
        snapshot_height: h,
    })
}
