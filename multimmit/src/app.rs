//! The consensus-facing application of one epoch: produces this validator's chain of blocks from
//! the ABCI mempool (plus pending registry transactions) and verifies other producers' blocks.

use crate::{
    body::{Attestation, Block, Body, MAX_ATTESTATIONS},
    committee::Suite,
    config::MAX_REGISTRY_TXS,
    lanes,
    shared::Shared,
};
use commonware_abci::{Driver, driver::tx_hash};
use commonware_consensus::{
    Automaton, Heightable as _,
    multimmit::{marshal, types::Context},
};
use commonware_cryptography::{Digestible as _, Sha256, sha256::Digest};
use commonware_utils::channel::oneshot;
use std::{
    collections::{HashMap, HashSet},
    future::{Future, ready},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tracing::{debug, warn};

pub type Marshal = marshal::Mailbox<Sha256, Suite, Body>;

/// A future producer timestamp beyond this is waited out before DA-voting.
pub const MAX_CLOCK_DRIFT_MS: u64 = 3_000;
/// Minimum interval between two of our blocks that carry transactions.
const MIN_INTERVAL: Duration = Duration::from_millis(200);
/// Transactions included in one of our blocks stay excluded from later blocks this long (they
/// leave the mempool once executed; the expiry recovers transactions whose block was dropped at
/// an epoch boundary).
const IN_FLIGHT_EXPIRY: Duration = Duration::from_secs(30);

/// Producer state shared by all epochs (so in-flight transactions carry across instances).
#[derive(Default)]
pub struct Producer {
    last_build: Option<Instant>,
    last_timestamp: u64,
    first_seen: HashMap<[u8; 32], Instant>,
    in_flight: HashMap<[u8; 32], Instant>,
    /// Highest ABCI height this producer attested.
    last_attested: i64,
}

/// Attested heights may run ahead of a verifier's own execution by at most this much (it waits
/// for its execution to catch up before voting); further is invalid.
const MAX_ATTESTATION_LEAD: i64 = 256;

/// Our attestation of the executed ABCI block at `height` (`None` if not in the local store).
pub fn attestation(driver: &Driver, height: i64) -> Option<Attestation> {
    let record = driver.block(height)?;
    let app_hash = if height > driver.genesis().initial_height {
        driver.block(height - 1)?.app_hash
    } else {
        bytes::Bytes::new()
    };
    Some(Attestation {
        height,
        block_hash: record.hash[..].try_into().ok()?,
        parent_hash: record.parent_hash[..].try_into().ok()?,
        time_ms: record.time_ms,
        square_size: record.square_size,
        data_root: record.data_root,
        app_hash,
    })
}

#[derive(Clone)]
pub struct App {
    shared: Shared,
    marshal: Marshal,
    epoch: u64,
    chains: u32,
    block_time: Duration,
    max_txs: usize,
    max_bytes: usize,
    producer: Arc<Mutex<Producer>>,
}

impl App {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        shared: Shared,
        marshal: Marshal,
        epoch: u64,
        chains: u32,
        block_time: Duration,
        max_txs: usize,
        max_bytes: usize,
        producer: Arc<Mutex<Producer>>,
    ) -> Self {
        Self {
            shared,
            marshal,
            epoch,
            chains,
            block_time,
            max_txs,
            max_bytes,
            producer,
        }
    }

    async fn candidates(&self, chain: u32) -> Vec<bytes::Bytes> {
        let txs = self.shared.driver.mempool_txs(self.max_txs * 4).await;
        let now = Instant::now();
        let mut p = self.producer.lock().unwrap();
        let live: HashSet<[u8; 32]> = txs.iter().map(|t| tx_hash(t)).collect();
        p.first_seen.retain(|h, _| live.contains(h));
        p.in_flight
            .retain(|h, at| live.contains(h) && now.duration_since(*at) < IN_FLIGHT_EXPIRY);
        let mut out = Vec::new();
        let mut bytes = 0;
        for tx in txs {
            let h = tx_hash(&tx);
            if p.in_flight.contains_key(&h) {
                continue;
            }
            let seen = *p.first_seen.entry(h).or_insert(now);
            if lanes::owner(&tx, self.chains) != chain
                && now.duration_since(seen) < lanes::FALLBACK_AFTER
            {
                continue;
            }
            if out.len() >= self.max_txs || bytes + tx.len() > self.max_bytes {
                break;
            }
            bytes += tx.len();
            out.push(tx);
        }
        out
    }

    fn registry_candidates(&self) -> Vec<crate::config::RegistryTx> {
        let validators = self
            .shared
            .config(self.epoch)
            .map(|c| c.validators)
            .unwrap_or_default();
        let registry = self.shared.registry.lock().unwrap().registry.clone();
        self.shared.registry_pool.candidates(
            &self.shared.chain_id(),
            &registry,
            |k| validators.iter().any(|(v, _)| v == k),
            MAX_REGISTRY_TXS,
        )
    }

    async fn build(
        &self,
        context: Context<Digest>,
        response: &mut oneshot::Sender<Digest>,
    ) -> Option<Arc<Block>> {
        let chain = context.chain().get();
        loop {
            if response.is_closed() {
                return None;
            }
            // Only the epoch being executed produces: blocks of an ended epoch are dropped.
            if self.shared.current_epoch() != self.epoch {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            let txs = self.candidates(chain).await;
            let registry = self.registry_candidates();
            let since = self
                .producer
                .lock()
                .unwrap()
                .last_build
                .map_or(Duration::MAX, |t| t.elapsed());
            let busy = !txs.is_empty() || !registry.is_empty();
            if (busy && since >= MIN_INTERVAL) || since >= self.block_time {
                let now = Instant::now();
                let mut p = self.producer.lock().unwrap();
                let timestamp_ms = Driver::now_ms().max(p.last_timestamp);
                p.last_timestamp = timestamp_ms;
                // Attest every block executed since our last attestation (the newest ones if we
                // fell behind): validators check these before voting, which certifies data roots
                // and app hashes for light clients.
                let executed = self.shared.driver.state().height;
                let from = p.last_attested.max(executed - MAX_ATTESTATIONS as i64) + 1;
                let attestations: Vec<Attestation> = (from..=executed)
                    .filter_map(|h| attestation(&self.shared.driver, h))
                    .collect();
                if let Some(a) = attestations.last() {
                    p.last_attested = a.height;
                }
                p.last_build = Some(now);
                for tx in &txs {
                    p.in_flight.insert(tx_hash(tx), now);
                }
                let body = Body {
                    timestamp_ms,
                    txs,
                    registry,
                    attestations,
                };
                return Some(Arc::new(Block::from_context(context, body)));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Automaton for App {
    type Context = Context<Digest>;
    type Digest = Digest;

    fn propose(
        &mut self,
        context: Self::Context,
    ) -> impl Future<Output = oneshot::Receiver<Digest>> + Send {
        let (mut response, receiver) = oneshot::channel();
        let app = self.clone();
        tokio::spawn(async move {
            let Some(block) = app.build(context, &mut response).await else {
                return;
            };
            let digest = block.body().digest();
            let txs = block.body().txs.len();
            match app.marshal.stage_block(block).await {
                Ok(_) => {
                    debug!(
                        epoch = app.epoch,
                        height = context.height().get(),
                        txs,
                        "produced block"
                    );
                    let _ = response.send(digest);
                }
                Err(err) => warn!(%err, "cannot stage produced block"),
            }
        });
        ready(receiver)
    }

    fn verify(
        &mut self,
        context: Self::Context,
        body: Self::Digest,
    ) -> impl Future<Output = oneshot::Receiver<bool>> + Send {
        let (mut response, receiver) = oneshot::channel();
        let marshal = self.marshal.clone();
        let driver = self.shared.driver.clone();
        tokio::spawn(async move {
            let header = context.header(body);
            let reference = header.block_ref::<Sha256>();
            let block = tokio::select! {
                _ = response.closed() => return,
                b = marshal.subscribe_block(reference) => b,
            };
            let block = match block {
                Ok(b) => b,
                Err(err) => {
                    debug!(%err, "block subscription closed");
                    return;
                }
            };
            if block.header() != &header {
                let _ = response.send(false);
                return;
            }
            // A timestamp from the future is not invalid, just early: wait until our clock is
            // within the allowed drift (honest DA voters thus bound ABCI block time).
            let ts = block.body().timestamp_ms;
            let now = Driver::now_ms();
            if ts > now + MAX_CLOCK_DRIFT_MS {
                let wait = Duration::from_millis(ts - now - MAX_CLOCK_DRIFT_MS);
                tokio::select! {
                    _ = response.closed() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
            // Attestations must match our own execution: wait until we have executed each
            // attested height (the producer did, so we will), then compare.
            for a in &block.body().attestations {
                if a.height > driver.state().height + MAX_ATTESTATION_LEAD {
                    warn!(
                        height = a.height,
                        "attestation too far ahead of our execution"
                    );
                    let _ = response.send(false);
                    return;
                }
                let mut state = driver.subscribe();
                while state.borrow().height < a.height {
                    tokio::select! {
                        _ = response.closed() => return,
                        changed = state.changed() => if changed.is_err() { return },
                    }
                }
                if let Some(ours) = attestation(&driver, a.height)
                    && &ours != a
                {
                    warn!(
                        height = a.height,
                        producer = header.chain().get(),
                        ours = ?ours,
                        theirs = ?a,
                        "attestation differs from our execution; rejecting producer block"
                    );
                    let _ = response.send(false);
                    return;
                }
            }
            let _ = response.send(true);
        });
        ready(receiver)
    }
}
