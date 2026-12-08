//! Persistent block / transaction index (redb).
//!
//! Every executed block is written *before* the app's `Commit`, together with the validator set
//! it produced, so the index never lags the application: on a crash between the two, the block is
//! re-executed on restart and its record rewritten with identical contents.

use crate::{
    driver::{TxHash, Validator, tx_hash},
    proto::abci as pb,
    query::{Events, Query},
};
use anyhow::Context as _;
use bytes::Bytes;
use prost::Message;
use redb::{
    Database, MultimapTableDefinition, ReadableDatabase, ReadableMultimapTable, ReadableTable,
    TableDefinition,
};
use std::{path::Path, sync::Arc};

const BLOCKS: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const TXS: TableDefinition<&[u8], u64> = TableDefinition::new("txs");
const TX_EVENTS: MultimapTableDefinition<&str, u64> = MultimapTableDefinition::new("tx_events");
const BLOCK_EVENTS: MultimapTableDefinition<&str, u64> =
    MultimapTableDefinition::new("block_events");
const VALSETS: TableDefinition<u64, &[u8]> = TableDefinition::new("valsets");
/// Block hash -> height.
const BLOCK_HASHES: TableDefinition<&[u8], u64> = TableDefinition::new("block_hashes");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

/// Max length of an indexed `key=value` string.
const MAX_INDEX_KEY: usize = 512;

fn pack(height: u64, index: u32) -> u64 {
    (height << 20) | u64::from(index)
}

fn unpack(v: u64) -> (u64, u32) {
    (v >> 20, (v & 0xFFFFF) as u32)
}

/// Execution record of a committed block.
#[derive(Clone, PartialEq, Message)]
pub struct BlockRecord {
    #[prost(int64, tag = "1")]
    pub height: i64,
    #[prost(bytes = "bytes", tag = "2")]
    pub hash: Bytes,
    #[prost(bytes = "bytes", tag = "3")]
    pub parent_hash: Bytes,
    #[prost(uint64, tag = "4")]
    pub time_ms: u64,
    #[prost(bytes = "bytes", tag = "5")]
    pub proposer: Bytes,
    /// Transactions as executed (empty if the app rejected the block in `ProcessProposal`).
    #[prost(bytes = "bytes", repeated, tag = "6")]
    pub txs: Vec<Bytes>,
    #[prost(message, optional, tag = "7")]
    pub result: Option<pb::ResponseFinalizeBlock>,
    #[prost(bytes = "bytes", tag = "8")]
    pub app_hash: Bytes,
    /// The app rejected the block in `ProcessProposal`; it was executed with no transactions.
    #[prost(bool, tag = "9")]
    pub rejected: bool,
    #[prost(message, optional, tag = "10")]
    pub last_commit: Option<pb::CommitInfo>,
    /// Data square size of the block's data commitment (celestia-app; 0 otherwise).
    #[prost(uint64, tag = "11")]
    pub square_size: u64,
    /// Data root of the block (celestia-app's `data_hash`; empty otherwise).
    #[prost(bytes = "bytes", tag = "12")]
    pub data_root: Bytes,
}

impl BlockRecord {
    pub fn result(&self) -> pb::ResponseFinalizeBlock {
        self.result.clone().unwrap_or_default()
    }

    pub fn tx_result(&self, index: u32) -> pb::ExecTxResult {
        self.result
            .as_ref()
            .and_then(|r| r.tx_results.get(index as usize).cloned())
            .unwrap_or_default()
    }

    /// Transaction `index` as executed by `FinalizeBlock`: a celestia `BlobTx` without its blobs
    /// (what celestia-core indexes and returns from `/tx` and `Tx` events).
    pub fn executed_tx(&self, index: u32) -> Bytes {
        let tx = &self.txs[index as usize];
        crate::proto_wire::unwrap_blob_tx(tx).unwrap_or_else(|| tx.clone())
    }

    /// Events of transaction `index` in CometBFT's composite-key form.
    pub fn tx_events(&self, index: u32) -> Events {
        let mut ev = Events::new();
        ev.insert("tm.event".into(), vec!["Tx".into()]);
        if let Some(tx) = self.txs.get(index as usize) {
            ev.insert("tx.hash".into(), vec![hex::encode_upper(tx_hash(tx))]);
        }
        ev.insert("tx.height".into(), vec![self.height.to_string()]);
        for e in self.tx_result(index).events {
            for a in e.attributes {
                ev.entry(format!("{}.{}", e.r#type, a.key))
                    .or_default()
                    .push(a.value);
            }
        }
        ev
    }

    /// Events of the block (`finalize_block_events`).
    pub fn block_events(&self) -> Events {
        let mut ev = Events::new();
        ev.insert("tm.event".into(), vec!["NewBlock".into()]);
        ev.insert("block.height".into(), vec![self.height.to_string()]);
        for e in self.result().events {
            for a in e.attributes {
                ev.entry(format!("{}.{}", e.r#type, a.key))
                    .or_default()
                    .push(a.value);
            }
        }
        ev
    }
}

#[derive(Clone)]
pub struct Store {
    db: Arc<Database>,
}

fn index_keys(ev: &Events) -> Vec<String> {
    let mut keys = Vec::new();
    for (k, vs) in ev {
        if k == "tm.event" {
            continue;
        }
        for v in vs {
            let key = format!("{k}={v}");
            if key.len() <= MAX_INDEX_KEY {
                keys.push(key);
            }
        }
    }
    keys.sort();
    keys.dedup();
    keys
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let db = Database::create(path).with_context(|| format!("opening {}", path.display()))?;
        let txn = db.begin_write()?;
        {
            txn.open_table(BLOCKS)?;
            txn.open_table(TXS)?;
            txn.open_multimap_table(TX_EVENTS)?;
            txn.open_multimap_table(BLOCK_EVENTS)?;
            txn.open_table(VALSETS)?;
            txn.open_table(BLOCK_HASHES)?;
            txn.open_table(META)?;
        }
        txn.commit()?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Persist an executed block and (optionally) the validator set in effect after it.
    pub fn put_block(
        &self,
        record: &BlockRecord,
        validators: Option<&[Validator]>,
    ) -> anyhow::Result<()> {
        let height = record.height as u64;
        let txn = self.db.begin_write()?;
        {
            // Overwrites are idempotent (same block re-executed after a crash), except for the
            // multimap indices which simply re-insert identical entries.
            let mut blocks = txn.open_table(BLOCKS)?;
            blocks.insert(height, record.encode_to_vec().as_slice())?;
            if !record.hash.is_empty() {
                txn.open_table(BLOCK_HASHES)?
                    .insert(&record.hash[..], height)?;
            }
            let mut txs = txn.open_table(TXS)?;
            let mut tx_events = txn.open_multimap_table(TX_EVENTS)?;
            for (i, tx) in record.txs.iter().enumerate() {
                let packed = pack(height, i as u32);
                txs.insert(&tx_hash(tx)[..], packed)?;
                for key in index_keys(&record.tx_events(i as u32)) {
                    tx_events.insert(key.as_str(), packed)?;
                }
            }
            let mut block_events = txn.open_multimap_table(BLOCK_EVENTS)?;
            for key in index_keys(&record.block_events()) {
                block_events.insert(key.as_str(), height)?;
            }
            if let Some(vals) = validators {
                let mut valsets = txn.open_table(VALSETS)?;
                valsets.insert(
                    height,
                    serde_json::to_vec(&encode_validators(vals))?.as_slice(),
                )?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    /// Record the validator set in effect at `height` (used for the genesis set).
    pub fn put_validators(&self, height: u64, vals: &[Validator]) -> anyhow::Result<()> {
        let txn = self.db.begin_write()?;
        {
            let mut valsets = txn.open_table(VALSETS)?;
            valsets.insert(
                height,
                serde_json::to_vec(&encode_validators(vals))?.as_slice(),
            )?;
        }
        txn.commit()?;
        Ok(())
    }

    /// The validator set in effect after executing `height` (latest change at or below it).
    pub fn validators_at(&self, height: u64) -> anyhow::Result<Option<Vec<Validator>>> {
        let txn = self.db.begin_read()?;
        let t = txn.open_table(VALSETS)?;
        let mut range = t.range(..=height)?;
        match range.next_back() {
            Some(entry) => {
                let (_, v) = entry?;
                let stored: Vec<StoredValidator> = serde_json::from_slice(v.value())?;
                Ok(Some(decode_validators(&stored)?))
            }
            None => Ok(None),
        }
    }

    pub fn block(&self, height: i64) -> Option<BlockRecord> {
        let txn = self.db.begin_read().ok()?;
        let t = txn.open_table(BLOCKS).ok()?;
        let v = t.get(height as u64).ok()??;
        BlockRecord::decode(v.value()).ok()
    }

    pub fn block_by_hash(&self, hash: &[u8]) -> Option<BlockRecord> {
        let height = {
            let txn = self.db.begin_read().ok()?;
            let t = txn.open_table(BLOCK_HASHES).ok()?;
            t.get(hash).ok()??.value()
        };
        self.block(height as i64)
    }

    pub fn latest_height(&self) -> Option<i64> {
        let txn = self.db.begin_read().ok()?;
        let t = txn.open_table(BLOCKS).ok()?;
        let (k, _) = t.last().ok()??;
        Some(k.value() as i64)
    }

    pub fn earliest_height(&self) -> Option<i64> {
        let txn = self.db.begin_read().ok()?;
        let t = txn.open_table(BLOCKS).ok()?;
        let (k, _) = t.first().ok()??;
        Some(k.value() as i64)
    }

    pub fn tx(&self, hash: &TxHash) -> Option<(BlockRecord, u32)> {
        let packed = {
            let txn = self.db.begin_read().ok()?;
            let t = txn.open_table(TXS).ok()?;
            t.get(&hash[..]).ok()??.value()
        };
        let (h, i) = unpack(packed);
        Some((self.block(h as i64)?, i))
    }

    pub fn has_tx(&self, hash: &TxHash) -> bool {
        let Ok(txn) = self.db.begin_read() else {
            return false;
        };
        let Ok(t) = txn.open_table(TXS) else {
            return false;
        };
        matches!(t.get(&hash[..]), Ok(Some(_)))
    }

    pub fn get_meta(&self, key: &str) -> Option<Vec<u8>> {
        let txn = self.db.begin_read().ok()?;
        let t = txn.open_table(META).ok()?;
        Some(t.get(key).ok()??.value().to_vec())
    }

    pub fn put_meta(&self, key: &str, value: &[u8]) -> anyhow::Result<()> {
        let txn = self.db.begin_write()?;
        {
            txn.open_table(META)?.insert(key, value)?;
        }
        txn.commit()?;
        Ok(())
    }

    /// Find transactions matching `query`. Returns (height, index) in ascending order.
    pub fn search_txs(&self, query: &Query, max_scan: usize) -> anyhow::Result<Vec<(i64, u32)>> {
        let txn = self.db.begin_read()?;
        let mut candidates: Vec<(u64, u32)> = Vec::new();
        let keys = query.index_keys();
        if let Some(key) = keys.first() {
            let t = txn.open_multimap_table(TX_EVENTS)?;
            for v in t.get(key.as_str())? {
                candidates.push(unpack(v?.value()));
            }
        } else {
            // Scan blocks in the implied height range.
            let (lo, hi) = query.height_range("tx.height");
            let blocks = txn.open_table(BLOCKS)?;
            let lo = lo.unwrap_or(0).max(0) as u64;
            let hi = hi.map(|h| h.max(0) as u64).unwrap_or(u64::MAX);
            for entry in blocks.range(lo..=hi)? {
                let (_, v) = entry?;
                let b = BlockRecord::decode(v.value())?;
                for i in 0..b.txs.len() {
                    candidates.push((b.height as u64, i as u32));
                }
                if candidates.len() > max_scan {
                    break;
                }
            }
        }
        candidates.sort();
        candidates.dedup();
        drop(txn);
        let mut out = Vec::new();
        let mut cached: Option<BlockRecord> = None;
        for (h, i) in candidates {
            if cached.as_ref().map(|b| b.height as u64) != Some(h) {
                cached = self.block(h as i64);
            }
            if let Some(b) = &cached
                && query.matches(&b.tx_events(i))
            {
                out.push((h as i64, i));
            }
        }
        Ok(out)
    }

    /// Find blocks matching `query` (ascending heights).
    pub fn search_blocks(&self, query: &Query, max_scan: usize) -> anyhow::Result<Vec<i64>> {
        let txn = self.db.begin_read()?;
        let mut candidates: Vec<u64> = Vec::new();
        let keys = query.index_keys();
        if let Some(key) = keys.first() {
            let t = txn.open_multimap_table(BLOCK_EVENTS)?;
            for v in t.get(key.as_str())? {
                candidates.push(v?.value());
            }
        } else {
            let (lo, hi) = query.height_range("block.height");
            let blocks = txn.open_table(BLOCKS)?;
            let lo = lo.unwrap_or(0).max(0) as u64;
            let hi = hi.map(|h| h.max(0) as u64).unwrap_or(u64::MAX);
            for entry in blocks.range(lo..=hi)? {
                candidates.push(entry?.0.value());
                if candidates.len() > max_scan {
                    break;
                }
            }
        }
        candidates.sort();
        candidates.dedup();
        drop(txn);
        Ok(candidates
            .into_iter()
            .filter(|h| {
                self.block(*h as i64)
                    .is_some_and(|b| query.matches(&b.block_events()))
            })
            .map(|h| h as i64)
            .collect())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredValidator {
    pub_key: String,
    power: i64,
}

fn encode_validators(vals: &[Validator]) -> Vec<StoredValidator> {
    use base64::Engine as _;
    vals.iter()
        .map(|v| StoredValidator {
            pub_key: base64::engine::general_purpose::STANDARD.encode(v.public_key),
            power: v.power,
        })
        .collect()
}

fn decode_validators(stored: &[StoredValidator]) -> anyhow::Result<Vec<Validator>> {
    use base64::Engine as _;
    stored
        .iter()
        .map(|s| {
            let pk: [u8; 32] =
                base64::engine::general_purpose::STANDARD.decode(&s.pub_key)?[..].try_into()?;
            Ok(Validator::new(pk, s.power))
        })
        .collect()
}
