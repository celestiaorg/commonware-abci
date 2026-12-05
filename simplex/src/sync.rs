//! State sync: join a running chain from an application snapshot instead of replaying from
//! genesis.
//!
//! Every node serves a small request/response protocol on a dedicated p2p channel:
//! finalized blocks (with their finalization if stored), the latest finalized tip, the
//! application's snapshots (`ListSnapshots`) and snapshot chunks (`LoadSnapshotChunk`).
//!
//! A new node with an empty application (`--state-sync-trust <height>:<block hash>`, like
//! CometBFT's `trust_height`/`trust_hash`):
//!
//! 1. Fetches the trusted block and walks its parents back to the previous epoch's last block,
//!    which commits to the trusted epoch's [`EpochConfig`] (validators, stake, registry).
//! 2. Hops forward epoch by epoch: the last block of each epoch, verified with that epoch's
//!    finalization certificate (> 2/3 of stake), commits to the next epoch's configuration.
//! 3. Verifies the peer's latest finalized tip `F` with the current epoch's configuration and
//!    downloads the blocks between a snapshot height `H` and `F` (authenticated by the hash chain).
//!    Snapshot heights are configuration heights (`snapshot-interval = epoch_length`), so the
//!    validator set and registry at `H` are known exactly from the committed configuration.
//! 4. Restores the snapshot through ABCI (`OfferSnapshot` / `ApplySnapshotChunk`), executes
//!    `H+1..=F`, and requires an attestation of a height `>= H` in those finalized blocks to
//!    match the locally computed app hash - which authenticates the restored state.
//! 5. Starts marshal from `F` (`Start::Floor`), then runs consensus normally.

use crate::{
    application::{RegistryState, Shared, digest_bytes},
    block::{Block, MAX_VALIDATORS, Scheme},
    config::EpochConfig,
};
use bytes::{BufMut, Bytes};
use commonware_abci::{Driver, proto::abci as pb};
use commonware_codec::{
    Buf, Decode as _, DecodeExt as _, Encode as _, EncodeSize, Error, RangeCfg, Read, ReadExt,
    Write, varint::UInt,
};
use commonware_consensus::{
    Epochable as _, Heightable as _,
    marshal::{core::Mailbox as MarshalMailbox, standard::Standard},
    simplex::types::Finalization,
    types::Height,
};
use commonware_cryptography::{
    Digested, Digestible as _, certificate::Provider as _, ed25519, sha256::Digest,
};
use commonware_p2p::{Receiver, Recipients, Sender};
use commonware_parallel::Sequential;
use rand_core::CryptoRng;
use std::{
    collections::HashMap,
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
    driver: Driver,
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
                    let driver = driver.clone();
                    let marshal = marshal.clone();
                    let mut sender = sender.clone();
                    tokio::spawn(async move {
                        let res = serve(&driver, &marshal, req).await;
                        let msg = Message::Response(id, res).encode();
                        let _ = sender.send(Recipients::One(peer), msg, false);
                    });
                }
            }
        }
    });
    client
}

async fn serve(driver: &Driver, marshal: &MarshalCell, req: Request) -> Response {
    match req {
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

    /// Like [`Self::block`], but returns `None` as soon as a peer answers that it does not have
    /// the block (e.g. the last block of the current epoch).
    async fn maybe_block(
        &self,
        peers: &[ed25519::PublicKey],
        height: Height,
    ) -> anyhow::Result<Option<(Digested<Block>, Option<Fin>)>> {
        self.ask(peers, Request::Block(height.get()), "block", |r| match r {
            Response::Block(Some(b), f) if b.height == height => {
                let d = b.digest();
                Some(Some((Digested::precomputed(b, d), f)))
            }
            Response::Block(None, _) => Some(None),
            _ => None,
        })
        .await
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

/// Run state sync (see module docs).
pub async fn state_sync<S, R>(
    client: &SyncClient<S>,
    peers: &[ed25519::PublicKey],
    shared: &Shared,
    rng: &mut R,
    trust_height: i64,
    trust_hash: [u8; 32],
) -> anyhow::Result<Synced>
where
    S: Sender<PublicKey = ed25519::PublicKey>,
    R: CryptoRng,
{
    let driver = &shared.driver;
    let epochs = &shared.epochs;
    let offset = driver.genesis().initial_height - 1;
    let len = epochs.chain.epoch_length;

    // 1. Trusted block and its epoch's configuration.
    let t = Height::new((trust_height - offset) as u64);
    let (trusted, _) = client.block(peers, t).await?;
    anyhow::ensure!(
        digest_bytes(&trusted.digest()) == trust_hash,
        "trusted block hash mismatch at height {trust_height}"
    );
    let mut epoch = epochs.epoch_of(t);
    let prev = epoch
        .previous()
        .ok_or_else(|| anyhow::anyhow!("trust height must be after the first epoch"))?;
    let boundary_height = epochs.last(prev);
    let mut cursor = trusted.clone();
    while cursor.height() > boundary_height {
        let (parent, _) = client
            .block(peers, cursor.height().previous().unwrap())
            .await?;
        anyhow::ensure!(
            parent.digest() == cursor.inner().parent,
            "broken hash chain"
        );
        cursor = parent;
    }
    let config = cursor
        .inner()
        .config
        .clone()
        .ok_or_else(|| anyhow::anyhow!("epoch boundary block has no config"))?;
    epochs.store_config(epoch, &config)?;
    epochs.store_boundary(epoch, cursor.digest())?;
    info!(%epoch, trust_height, "state sync: trusted epoch configuration");

    // 2. Hop forward through epochs.
    loop {
        let last = epochs.last(epoch);
        let Some((b, Some(fin))) = client.maybe_block(peers, last).await? else {
            break;
        };
        let scheme = epochs
            .scheme(epoch)
            .ok_or_else(|| anyhow::anyhow!("no scheme for epoch {epoch}"))?;
        anyhow::ensure!(
            fin.epoch() == epoch
                && fin.proposal.payload == b.digest()
                && fin.verify(rng, scheme.as_ref(), &Sequential),
            "invalid finalization for the last block of epoch {epoch}"
        );
        let next: EpochConfig = b
            .inner()
            .config
            .clone()
            .ok_or_else(|| anyhow::anyhow!("epoch {epoch} last block has no config"))?;
        epoch = epoch.next();
        epochs.store_config(epoch, &next)?;
        epochs.store_boundary(epoch, b.digest())?;
        info!(%epoch, validators = next.validators.len(), "state sync: verified epoch transition");
    }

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

    // 4. Pick a snapshot at a configuration height whose next config we know.
    let snapshots = client
        .ask(peers, Request::Snapshots, "snapshots", |r| match r {
            Response::Snapshots(s) if !s.is_empty() => Some(s),
            _ => None,
        })
        .await?;
    let snapshot = snapshots
        .into_iter()
        .filter(|s| {
            let h = s.height as i64 - offset;
            h > 0
                && (h as u64).is_multiple_of(len)
                && (h as u64) + 2 <= f.get()
                && epochs.epoch_of(Height::new(h as u64)) < epoch
        })
        .max_by_key(|s| s.height)
        .ok_or_else(|| {
            anyhow::anyhow!("no usable snapshot (need one at a multiple of the epoch length)")
        })?;
    let h = Height::new(snapshot.height - offset as u64);
    let snap_epoch = epochs.epoch_of(h);
    let restored_config = epochs
        .config(snap_epoch.next())
        .ok_or_else(|| anyhow::anyhow!("config of epoch {} unknown", snap_epoch.next()))?;

    // 5. Blocks H..=F via the hash chain from the verified tip (plus H-1 for the config of H's
    //    epoch, already known if the trust point was early enough).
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
    if epochs.config(snap_epoch).is_none() {
        let (prev, _) = client.block(peers, h.previous().unwrap()).await?;
        anyhow::ensure!(
            prev.digest() == snap_block.inner().parent,
            "broken hash chain"
        );
        let c = prev
            .inner()
            .config
            .clone()
            .ok_or_else(|| anyhow::anyhow!("missing config"))?;
        epochs.store_config(snap_epoch, &c)?;
        epochs.store_boundary(snap_epoch, prev.digest())?;
    }

    // The app hash of H, if a downloaded finalized block attests it.
    let expected = blocks
        .iter()
        .filter_map(|b| b.inner().attestation.as_ref())
        .find(|a| a.height == h)
        .map(|a| a.app_hash.clone());
    anyhow::ensure!(
        blocks
            .iter()
            .filter_map(|b| b.inner().attestation.as_ref())
            .any(|a| a.height >= h),
        "no attestation covers the snapshot height yet (retry later)"
    );

    // 6. Restore.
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
            expected.clone().unwrap_or_default(),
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
            restored_config.app_validators(),
        )
        .await?;
    if let Some(expected) = expected {
        anyhow::ensure!(
            expected == app_hash,
            "restored app hash does not match the finalized attestation"
        );
        info!("state sync: restored app hash matches the finalized attestation");
    }

    // Registry at H is the one committed for the next epoch.
    {
        let mut state = shared.registry.lock().unwrap();
        *state = RegistryState {
            height: h.get(),
            registry: restored_config.registry.clone(),
        };
        state.persist(driver)?;
    }
    epochs.store_registry_at(snap_epoch, &restored_config.registry)?;
    driver.put_meta(FLOOR_KEY, &floor.encode())?;

    Ok(Synced {
        blocks,
        snapshot_height: h,
    })
}
