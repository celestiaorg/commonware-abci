//! The consensus-facing application: produces this validator's chain of blocks from the ABCI
//! mempool and verifies other producers' blocks.

use crate::{
    body::{Block, Body},
    committee::Suite,
    lanes,
};
use commonware_abci::{Driver, driver::tx_hash};
use commonware_consensus::{
    Automaton, Heightable as _,
    multimmit::{
        marshal,
        types::{ChainId, Context},
    },
};
use commonware_cryptography::{Digestible as _, Sha256, sha256::Digest};
use commonware_utils::channel::oneshot;
use std::{
    collections::HashMap,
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
/// leave the mempool once executed; the expiry recovers transactions whose block was dropped).
const IN_FLIGHT_EXPIRY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Producer {
    last_build: Option<Instant>,
    last_timestamp: u64,
    /// First time each mempool transaction was seen (for the lane fallback).
    first_seen: HashMap<[u8; 32], Instant>,
    /// Transactions in our own unexecuted blocks.
    in_flight: HashMap<[u8; 32], Instant>,
}

#[derive(Clone)]
pub struct App {
    driver: Driver,
    marshal: Marshal,
    chain: Option<ChainId>,
    chains: u32,
    block_time: Duration,
    max_txs: usize,
    max_bytes: usize,
    producer: Arc<Mutex<Producer>>,
}

impl App {
    pub fn new(
        driver: Driver,
        marshal: Marshal,
        chain: Option<ChainId>,
        chains: u32,
        block_time: Duration,
        max_txs: usize,
        max_bytes: usize,
    ) -> Self {
        Self {
            driver,
            marshal,
            chain,
            chains,
            block_time,
            max_txs,
            max_bytes,
            producer: Arc::default(),
        }
    }

    /// Mempool transactions this producer should include now.
    async fn candidates(&self, chain: ChainId) -> Vec<bytes::Bytes> {
        let txs = self.driver.mempool_txs(self.max_txs * 4).await;
        let now = Instant::now();
        let mut p = self.producer.lock().unwrap();
        let live: std::collections::HashSet<[u8; 32]> = txs.iter().map(|t| tx_hash(t)).collect();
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
            let mine = lanes::owner(&tx, self.chains) == chain.get();
            if !mine && now.duration_since(seen) < lanes::FALLBACK_AFTER {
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

    async fn build(
        &self,
        context: Context<Digest>,
        response: &mut oneshot::Sender<Digest>,
    ) -> Option<Arc<Block>> {
        let chain = context.chain();
        loop {
            if response.is_closed() {
                return None;
            }
            let txs = self.candidates(chain).await;
            let since = self
                .producer
                .lock()
                .unwrap()
                .last_build
                .map_or(Duration::MAX, |t| t.elapsed());
            if (!txs.is_empty() && since >= MIN_INTERVAL) || since >= self.block_time {
                let now = Instant::now();
                let mut p = self.producer.lock().unwrap();
                let timestamp_ms = Driver::now_ms().max(p.last_timestamp);
                p.last_timestamp = timestamp_ms;
                p.last_build = Some(now);
                for tx in &txs {
                    p.in_flight.insert(tx_hash(tx), now);
                }
                let body = Body { timestamp_ms, txs };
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
            if Some(context.chain()) != app.chain {
                warn!(
                    chain = context.chain().get(),
                    "asked to build for a chain we do not own"
                );
                return;
            }
            let Some(block) = app.build(context, &mut response).await else {
                return;
            };
            let digest = block.body().digest();
            let txs = block.body().txs.len();
            match app.marshal.stage_block(block).await {
                Ok(_) => {
                    debug!(height = context.height().get(), txs, "produced block");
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
            // within the allowed drift (honest validators thus bound ABCI block time).
            let ts = block.body().timestamp_ms;
            let now = Driver::now_ms();
            if ts > now + MAX_CLOCK_DRIFT_MS {
                let wait = Duration::from_millis(ts - now - MAX_CLOCK_DRIFT_MS);
                tokio::select! {
                    _ = response.closed() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
            let _ = response.send(true);
        });
        ready(receiver)
    }
}
