//! A CometBFT-compatible JSON-RPC server (subset).
//!
//! Implements enough of the CometBFT RPC for standard Cosmos SDK tooling (`simd tx ...`,
//! `simd query ...`, CosmJS-style clients) to work against a chain whose consensus is *not*
//! CometBFT: `health`, `status`, `net_info`, `genesis`, `abci_info`, `abci_query` (with proofs),
//! `broadcast_tx_{async,sync,commit}`, `tx`, `tx_search`, `block`, `block_search`,
//! `block_results`, `validators`, `num_unconfirmed_txs`, `unconfirmed_txs`.
//!
//! Transports: JSON-RPC over `POST /`, the URI form (`GET /status`,
//! `GET /abci_query?path="..."`), and JSON-RPC over websocket at `/websocket`, which also supports
//! `subscribe` / `unsubscribe` / `unsubscribe_all` for `NewBlock`, `NewBlockHeader` and `Tx`
//! events with CometBFT query syntax.

use crate::{
    driver::{BlockRecord, Driver, tx_hash},
    genesis::address,
    proto::abci as pb,
    query::{Events, Query as EventQuery},
};
use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tracing::{debug, info};

/// Future returned by an [`Extension`]: `None` if the method is not handled.
pub type ExtensionFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<Result<Value, String>>> + Send>>;

/// Consensus-specific RPC methods (called for methods the CometBFT subset does not know).
pub type Extension = Arc<dyn Fn(String, Value) -> ExtensionFuture + Send + Sync>;

/// RPC server configuration.
#[derive(Clone)]
pub struct Config {
    /// Extra, consensus-engine specific methods.
    pub extension: Option<Extension>,
    pub listen: SocketAddr,
    pub moniker: String,
    /// ed25519 public key of the local validator (reported by `status`).
    pub validator: Option<[u8; 32]>,
    /// Advertised version string.
    pub version: String,
}

struct Ctx {
    driver: Driver,
    config: Config,
}

type RpcError = (i64, String, String);

fn internal(msg: impl ToString) -> RpcError {
    (-32603, "Internal error".into(), msg.to_string())
}

fn invalid(msg: impl ToString) -> RpcError {
    (-32602, "Invalid params".into(), msg.to_string())
}

/// Serve the RPC until the process exits.
pub async fn serve(driver: Driver, config: Config) -> anyhow::Result<()> {
    let listen = config.listen;
    let ctx = Arc::new(Ctx { driver, config });
    let app = Router::new()
        .route("/", post(jsonrpc))
        .route("/websocket", get(websocket))
        .route("/{method}", get(uri))
        .with_state(ctx);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    info!(%listen, "CometBFT-compatible RPC listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn jsonrpc(State(ctx): State<Arc<Ctx>>, Json(body): Json<Value>) -> Json<Value> {
    match body {
        Value::Array(reqs) => {
            let mut out = Vec::with_capacity(reqs.len());
            for r in reqs {
                out.push(single(&ctx, r).await);
            }
            Json(Value::Array(out))
        }
        r => Json(single(&ctx, r).await),
    }
}

async fn single(ctx: &Ctx, req: Value) -> Value {
    let id = req.get("id").cloned().unwrap_or(json!(-1));
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or(json!({}));
    debug!(method, "rpc request");
    respond(id, dispatch(ctx, method, &params, false).await)
}

async fn uri(
    State(ctx): State<Arc<Ctx>>,
    Path(method): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Value> {
    // URI params are either quoted strings (`"..."`), 0x-prefixed hex or bare numbers/bools.
    let params: serde_json::Map<String, Value> = q
        .into_iter()
        .map(|(k, v)| {
            let v = v.trim_matches('"').to_string();
            (k, Value::String(v))
        })
        .collect();
    Json(respond(
        json!(-1),
        dispatch(&ctx, &method, &Value::Object(params), true).await,
    ))
}

fn respond(id: Value, result: Result<Value, RpcError>) -> Value {
    match result {
        Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
        Err((code, message, data)) => json!({
            "jsonrpc": "2.0", "id": id,
            "error": {"code": code, "message": message, "data": data}
        }),
    }
}

// ---------------------------------------------------------------------------------------------
// Param helpers
// ---------------------------------------------------------------------------------------------

fn param<'a>(params: &'a Value, key: &str, pos: usize) -> Option<&'a Value> {
    match params {
        Value::Object(m) => m.get(key),
        Value::Array(a) => a.get(pos),
        _ => None,
    }
    .filter(|v| !v.is_null())
}

fn p_str(params: &Value, key: &str, pos: usize) -> Option<String> {
    param(params, key, pos).map(|v| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    })
}

fn p_i64(params: &Value, key: &str, pos: usize) -> Result<Option<i64>, RpcError> {
    match param(params, key, pos) {
        None => Ok(None),
        Some(Value::Number(n)) => Ok(n.as_i64()),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => s.parse().map(Some).map_err(invalid),
        Some(v) => Err(invalid(format!("expected integer for {key}, got {v}"))),
    }
}

fn p_bool(params: &Value, key: &str, pos: usize) -> bool {
    match param(params, key, pos) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s == "true",
        _ => false,
    }
}

fn decode_hex(s: &str) -> Result<Vec<u8>, RpcError> {
    hex::decode(s.trim_start_matches("0x").trim_start_matches("0X")).map_err(invalid)
}

/// `bytes.HexBytes` params (e.g. `abci_query.data`) are hex encoded.
fn p_hex(params: &Value, key: &str, pos: usize) -> Result<Vec<u8>, RpcError> {
    match p_str(params, key, pos) {
        None => Ok(vec![]),
        Some(s) => decode_hex(&s),
    }
}

/// `[]byte` params (e.g. `tx`, `tx.hash`) are base64 in JSON-RPC, and `0x` hex in URI form.
fn p_bytes(params: &Value, key: &str, pos: usize, uri: bool) -> Result<Vec<u8>, RpcError> {
    let s = p_str(params, key, pos).ok_or_else(|| invalid(format!("missing {key}")))?;
    if s.starts_with("0x") || s.starts_with("0X") {
        return decode_hex(&s);
    }
    if uri && s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit()) {
        return decode_hex(&s);
    }
    B64.decode(s.as_bytes()).map_err(invalid)
}

// ---------------------------------------------------------------------------------------------
// JSON encoders (CometBFT `cmtjson` conventions: int64 as string, []byte as base64,
// HexBytes as upper-case hex)
// ---------------------------------------------------------------------------------------------

fn rfc3339(ms: u64) -> String {
    let t = OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
    t.format(&Rfc3339).unwrap_or_default()
}

fn hexu(b: &[u8]) -> String {
    hex::encode_upper(b)
}

fn events_json(events: &[pb::Event]) -> Value {
    Value::Array(
        events
            .iter()
            .map(|e| {
                json!({
                    "type": e.r#type,
                    "attributes": e.attributes.iter().map(|a| json!({
                        "key": a.key, "value": a.value, "index": a.index
                    })).collect::<Vec<_>>()
                })
            })
            .collect(),
    )
}

fn exec_tx_result_json(r: &pb::ExecTxResult) -> Value {
    json!({
        "code": r.code,
        "data": B64.encode(&r.data),
        "log": r.log,
        "info": r.info,
        "gas_wanted": r.gas_wanted.to_string(),
        "gas_used": r.gas_used.to_string(),
        "events": events_json(&r.events),
        "codespace": r.codespace,
    })
}

fn check_tx_json(r: &pb::ResponseCheckTx) -> Value {
    json!({
        "code": r.code,
        "data": B64.encode(&r.data),
        "log": r.log,
        "info": r.info,
        "gas_wanted": r.gas_wanted.to_string(),
        "gas_used": r.gas_used.to_string(),
        "events": events_json(&r.events),
        "codespace": r.codespace,
    })
}

fn block_id(hash: &[u8]) -> Value {
    json!({"hash": hexu(hash), "parts": {"total": 0, "hash": ""}})
}

fn tx_json(block: &BlockRecord, index: u32) -> Value {
    let tx = &block.txs[index as usize];
    let result = block.tx_result(index);
    json!({
        "hash": hexu(&tx_hash(tx)),
        "height": block.height.to_string(),
        "index": index,
        "tx_result": exec_tx_result_json(&result),
        "tx": B64.encode(block.executed_tx(index)),
    })
}

// ---------------------------------------------------------------------------------------------
// Methods
// ---------------------------------------------------------------------------------------------

async fn dispatch(ctx: &Ctx, method: &str, params: &Value, uri: bool) -> Result<Value, RpcError> {
    let d = &ctx.driver;
    match method {
        "health" => Ok(json!({})),
        "status" => Ok(status(ctx)),
        "abci_info" => {
            let info = d.info().await.map_err(internal)?;
            Ok(json!({"response": {
                "data": info.data,
                "version": info.version,
                "app_version": info.app_version.to_string(),
                "last_block_height": info.last_block_height.to_string(),
                "last_block_app_hash": B64.encode(&info.last_block_app_hash),
            }}))
        }
        "abci_query" => {
            let path = p_str(params, "path", 0).unwrap_or_default();
            let data = p_hex(params, "data", 1)?;
            let height = p_i64(params, "height", 2)?.unwrap_or(0);
            let prove = p_bool(params, "prove", 3);
            let r = d
                .query(path, Bytes::from(data), height, prove)
                .await
                .map_err(internal)?;
            Ok(json!({"response": {
                "code": r.code,
                "log": r.log,
                "info": r.info,
                "index": r.index.to_string(),
                "key": if r.key.is_empty() { Value::Null } else { json!(B64.encode(&r.key)) },
                "value": if r.value.is_empty() { Value::Null } else { json!(B64.encode(&r.value)) },
                "proofOps": r.proof_ops.as_ref().map(|p| json!({
                    "ops": p.ops.iter().map(|op| json!({
                        "type": op.r#type,
                        "key": B64.encode(&op.key),
                        "data": B64.encode(&op.data),
                    })).collect::<Vec<_>>()
                })).unwrap_or(Value::Null),
                "height": r.height.to_string(),
                "codespace": r.codespace,
            }}))
        }
        "broadcast_tx_async" | "broadcast_tx_sync" => {
            let tx = Bytes::from(p_bytes(params, "tx", 0, uri)?);
            let hash = tx_hash(&tx);
            if method == "broadcast_tx_async" {
                let d = d.clone();
                tokio::spawn(async move {
                    let _ = d.submit_tx(tx).await;
                });
                return Ok(
                    json!({"code": 0, "data": "", "log": "", "codespace": "", "hash": hexu(&hash)}),
                );
            }
            let r = d.submit_tx(tx).await.map_err(internal)?;
            Ok(json!({
                "code": r.code,
                "data": hexu(&r.data),
                "log": r.log,
                "codespace": r.codespace,
                "hash": hexu(&hash),
            }))
        }
        "broadcast_tx_commit" => {
            let tx = Bytes::from(p_bytes(params, "tx", 0, uri)?);
            let hash = tx_hash(&tx);
            let check = d.submit_tx(tx).await.map_err(internal)?;
            if check.code != 0 {
                return Ok(json!({
                    "check_tx": check_tx_json(&check),
                    "tx_result": exec_tx_result_json(&Default::default()),
                    "hash": hexu(&hash),
                    "height": "0",
                }));
            }
            match d.wait_for_tx(&hash, Duration::from_secs(30)).await {
                Some((block, index)) => {
                    let result = block.tx_result(index);
                    Ok(json!({
                        "check_tx": check_tx_json(&check),
                        "tx_result": exec_tx_result_json(&result),
                        "hash": hexu(&hash),
                        "height": block.height.to_string(),
                    }))
                }
                None => Err(internal(
                    "timed out waiting for tx to be included in a block",
                )),
            }
        }
        "tx" => {
            let hash: [u8; 32] = p_bytes(params, "hash", 0, uri)?
                .try_into()
                .map_err(|_| invalid("hash must be 32 bytes"))?;
            match d.tx(&hash) {
                Some((block, index)) => Ok(tx_json(&block, index)),
                None => Err(internal(format!("tx ({}) not found", hexu(&hash)))),
            }
        }
        "block" => {
            let block = match p_i64(params, "height", 0)? {
                Some(h) if h > 0 => d.block(h),
                _ => d.latest_block(),
            }
            .ok_or_else(|| internal("block not found (not yet committed or pruned)"))?;
            Ok(block_json(ctx, &block))
        }
        "block_results" => {
            let block = match p_i64(params, "height", 0)? {
                Some(h) if h > 0 => d.block(h),
                _ => d.latest_block(),
            }
            .ok_or_else(|| internal("block not found (not yet committed or pruned)"))?;
            Ok(block_results_json(&block))
        }
        "validators" => {
            let vals = d.validators();
            Ok(json!({
                "block_height": d.state().height.to_string(),
                "validators": vals.iter().map(|v| json!({
                    "address": hexu(&v.address),
                    "pub_key": {"type": "tendermint/PubKeyEd25519", "value": B64.encode(v.public_key)},
                    "voting_power": v.power.to_string(),
                    "proposer_priority": "0",
                })).collect::<Vec<_>>(),
                "count": vals.len().to_string(),
                "total": vals.len().to_string(),
            }))
        }
        "num_unconfirmed_txs" | "unconfirmed_txs" => {
            let (n, bytes) = d.mempool_size().await;
            let txs = if method == "unconfirmed_txs" {
                let limit = p_i64(params, "limit", 0)?.unwrap_or(30).clamp(1, 100) as usize;
                json!(
                    d.mempool_txs(limit)
                        .await
                        .iter()
                        .map(|t| B64.encode(t))
                        .collect::<Vec<_>>()
                )
            } else {
                Value::Null
            };
            Ok(json!({
                "n_txs": n.to_string(), "total": n.to_string(),
                "total_bytes": bytes.to_string(), "txs": txs,
            }))
        }
        "tx_search" | "block_search" => {
            let raw = p_str(params, "query", 0).ok_or_else(|| invalid("missing query"))?;
            let query = EventQuery::parse(&raw).map_err(invalid)?;
            let page = p_i64(params, "page", 2)?.unwrap_or(1).max(1) as usize;
            let per_page = p_i64(params, "per_page", 3)?.unwrap_or(30).clamp(1, 100) as usize;
            let desc = p_str(params, "order_by", 4).is_some_and(|o| o == "desc" || o == "dsc");
            let store = d.store();
            if method == "tx_search" {
                let mut hits = store.search_txs(&query, 100_000).map_err(internal)?;
                if desc {
                    hits.reverse();
                }
                let total = hits.len();
                let txs: Vec<Value> = hits
                    .into_iter()
                    .skip((page - 1) * per_page)
                    .take(per_page)
                    .filter_map(|(h, i)| d.block(h).map(|b| tx_json(&b, i)))
                    .collect();
                Ok(json!({"txs": txs, "total_count": total.to_string()}))
            } else {
                let mut hits = store.search_blocks(&query, 100_000).map_err(internal)?;
                if desc {
                    hits.reverse();
                }
                let total = hits.len();
                let blocks: Vec<Value> = hits
                    .into_iter()
                    .skip((page - 1) * per_page)
                    .take(per_page)
                    .filter_map(|h| d.block(h).map(|b| block_json(ctx, &b)))
                    .collect();
                Ok(json!({"blocks": blocks, "total_count": total.to_string()}))
            }
        }
        "genesis" => {
            let g: Value = serde_json::from_slice(&d.genesis().raw).map_err(internal)?;
            Ok(json!({"genesis": g}))
        }
        "net_info" => Ok(json!({"listening": true, "listeners": [], "n_peers": "0", "peers": []})),
        _ => {
            if let Some(ext) = &ctx.config.extension
                && let Some(res) = ext(method.to_string(), params.clone()).await
            {
                return res.map_err(invalid);
            }
            Err((-32601, "Method not found".into(), method.to_string()))
        }
    }
}

fn status(ctx: &Ctx) -> Value {
    let d = &ctx.driver;
    let s = d.state();
    let latest = d.latest_block();
    let earliest = d.earliest_height().and_then(|h| d.block(h));
    let node_id = ctx
        .config
        .validator
        .map(|pk| hex::encode(address(&pk)))
        .unwrap_or_default();
    let validator_info = match ctx.config.validator {
        Some(pk) => {
            let power = d
                .validators()
                .iter()
                .find(|v| v.public_key == pk)
                .map(|v| v.power)
                .unwrap_or(0);
            json!({
                "address": hexu(&address(&pk)),
                "pub_key": {"type": "tendermint/PubKeyEd25519", "value": B64.encode(pk)},
                "voting_power": power.to_string(),
            })
        }
        None => Value::Null,
    };
    json!({
        "node_info": {
            "protocol_version": {"p2p": "8", "block": "11", "app": "0"},
            "id": node_id,
            "listen_addr": ctx.config.listen.to_string(),
            "network": d.chain_id(),
            "version": ctx.config.version,
            "channels": "",
            "moniker": ctx.config.moniker,
            "other": {"tx_index": "on", "rpc_address": format!("tcp://{}", ctx.config.listen)},
        },
        "sync_info": {
            "latest_block_hash": hexu(&s.block_hash),
            "latest_app_hash": hexu(&s.app_hash),
            "latest_block_height": s.height.to_string(),
            "latest_block_time": rfc3339(latest.as_ref().map(|b| b.time_ms).unwrap_or(s.time_ms)),
            "earliest_block_hash": earliest.as_ref().map(|b| hexu(&b.hash)).unwrap_or_default(),
            "earliest_app_hash": earliest.as_ref().map(|b| hexu(&b.app_hash)).unwrap_or_default(),
            "earliest_block_height": earliest.as_ref().map(|b| b.height).unwrap_or(0).to_string(),
            "earliest_block_time": rfc3339(earliest.as_ref().map(|b| b.time_ms).unwrap_or(0)),
            "catching_up": false,
        },
        "validator_info": validator_info,
    })
}

fn block_json(ctx: &Ctx, b: &BlockRecord) -> Value {
    let d = &ctx.driver;
    // CometBFT headers carry the app hash *before* executing the block.
    let prev_app_hash = d
        .block(b.height - 1)
        .map(|p| hexu(&p.app_hash))
        .unwrap_or_default();
    json!({
        "block_id": block_id(&b.hash),
        "block": {
            "header": {
                "version": {"block": "11", "app": "0"},
                "chain_id": d.chain_id(),
                "height": b.height.to_string(),
                "time": rfc3339(b.time_ms),
                "last_block_id": if b.height == 1 { block_id(&[]) } else { block_id(&b.parent_hash) },
                "last_commit_hash": "",
                "data_hash": hexu(&b.data_root),
                "validators_hash": "",
                "next_validators_hash": "",
                "consensus_hash": "",
                "app_hash": prev_app_hash,
                "last_results_hash": "",
                "evidence_hash": "",
                "proposer_address": hexu(&address(&b.proposer)),
            },
            "data": {
                "txs": b.txs.iter().map(|t| B64.encode(t)).collect::<Vec<_>>(),
                "square_size": b.square_size.to_string(),
                "hash": hexu(&b.data_root),
            },
            "evidence": {"evidence": []},
            // Votes recorded by consensus for this block (`decided_last_commit`). With
            // abci-simplex they refer to the attested ancestor, not necessarily height - 1.
            "last_commit": {
                "height": (b.height - 1).max(0).to_string(),
                "round": 0,
                "block_id": block_id(&b.parent_hash),
                "signatures": b.last_commit.as_ref().map(|c| c.votes.iter().map(|v| json!({
                    "block_id_flag": v.block_id_flag,
                    "validator_address": v.validator.as_ref().map(|x| hexu(&x.address)).unwrap_or_default(),
                    "timestamp": rfc3339(b.time_ms),
                    "signature": Value::Null,
                })).collect::<Vec<_>>()).unwrap_or_default(),
            },
        }
    })
}

fn block_results_json(block: &BlockRecord) -> Value {
    let result = block.result();
    json!({
        "height": block.height.to_string(),
        "txs_results": result.tx_results.iter().map(exec_tx_result_json).collect::<Vec<_>>(),
        "finalize_block_events": events_json(&result.events),
        "validator_updates": result.validator_updates.iter().map(|u| {
            let key = u.pub_key.as_ref().and_then(|k| k.sum.as_ref()).map(|s| match s {
                crate::proto::crypto::public_key::Sum::Ed25519(k) => json!({"type": "tendermint/PubKeyEd25519", "value": B64.encode(k)}),
                crate::proto::crypto::public_key::Sum::Secp256k1(k) => json!({"type": "tendermint/PubKeySecp256k1", "value": B64.encode(k)}),
            });
            json!({"pub_key": key, "power": u.power.to_string()})
        }).collect::<Vec<_>>(),
        "consensus_param_updates": Value::Null,
        "app_hash": B64.encode(&block.app_hash),
    })
}

fn events_map_json(ev: &Events) -> Value {
    json!(ev)
}

// ---------------------------------------------------------------------------------------------
// Websocket
// ---------------------------------------------------------------------------------------------

async fn websocket(State(ctx): State<Arc<Ctx>>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| ws_session(ctx, socket))
}

struct Subscription {
    id: Value,
    query: EventQuery,
}

async fn ws_session(ctx: Arc<Ctx>, socket: WebSocket) {
    let (mut tx, mut rx) = socket.split();
    let mut blocks = ctx.driver.subscribe_blocks();
    let mut subs: Vec<Subscription> = Vec::new();
    loop {
        tokio::select! {
            msg = rx.next() => {
                let Some(Ok(msg)) = msg else { return };
                let text = match msg {
                    Message::Text(t) => t.to_string(),
                    Message::Binary(b) => String::from_utf8_lossy(&b).to_string(),
                    Message::Ping(p) => { let _ = tx.send(Message::Pong(p)).await; continue }
                    Message::Close(_) => return,
                    _ => continue,
                };
                let Ok(req) = serde_json::from_str::<Value>(&text) else {
                    let _ = tx.send(Message::Text(respond(json!(-1), Err((-32700, "Parse error".into(), text))).to_string().into())).await;
                    continue;
                };
                let id = req.get("id").cloned().unwrap_or(json!(-1));
                let method = req.get("method").and_then(Value::as_str).unwrap_or("").to_string();
                let params = req.get("params").cloned().unwrap_or(json!({}));
                let reply = match method.as_str() {
                    "subscribe" => match p_str(&params, "query", 0).map(|q| EventQuery::parse(&q)) {
                        Some(Ok(query)) => {
                            subs.push(Subscription { id: id.clone(), query });
                            Ok(json!({}))
                        }
                        Some(Err(e)) => Err(invalid(e)),
                        None => Err(invalid("missing query")),
                    },
                    "unsubscribe" => {
                        let q = p_str(&params, "query", 0).unwrap_or_default();
                        let before = subs.len();
                        subs.retain(|s| s.query.raw != q);
                        if subs.len() == before { Err(internal("subscription not found")) } else { Ok(json!({})) }
                    }
                    "unsubscribe_all" => { subs.clear(); Ok(json!({})) }
                    _ => dispatch(&ctx, &method, &params, false).await,
                };
                if tx.send(Message::Text(respond(id, reply).to_string().into())).await.is_err() {
                    return;
                }
            }
            block = blocks.recv(), if !subs.is_empty() => {
                let block = match block {
                    Ok(b) => b,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => return,
                };
                for msg in events_for(&ctx, &block, &subs) {
                    if tx.send(Message::Text(msg.to_string().into())).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

fn events_for(ctx: &Ctx, block: &BlockRecord, subs: &[Subscription]) -> Vec<Value> {
    let mut out = Vec::new();
    let block_events = block.block_events();
    let mut header_events = block_events.clone();
    header_events.insert("tm.event".into(), vec!["NewBlockHeader".into()]);
    let tx_events: Vec<Events> = (0..block.txs.len() as u32)
        .map(|i| block.tx_events(i))
        .collect();
    for sub in subs {
        let event = |data: Value, events: &Events| {
            json!({
                "jsonrpc": "2.0",
                "id": sub.id,
                "result": {"query": sub.query.raw, "data": data, "events": events_map_json(events)},
            })
        };
        if sub.query.matches(&block_events) {
            let b = block_json(ctx, block);
            out.push(event(
                json!({"type": "tendermint/event/NewBlock", "value": {
                    "block": b["block"], "block_id": b["block_id"],
                    "result_finalize_block": block_results_json(block),
                }}),
                &block_events,
            ));
        }
        if sub.query.matches(&header_events) {
            let b = block_json(ctx, block);
            out.push(event(
                json!({"type": "tendermint/event/NewBlockHeader", "value": {"header": b["block"]["header"]}}),
                &header_events,
            ));
        }
        for (i, ev) in tx_events.iter().enumerate() {
            if sub.query.matches(ev) {
                out.push(event(
                    json!({"type": "tendermint/event/Tx", "value": {"TxResult": {
                        "height": block.height.to_string(),
                        "index": i,
                        "tx": B64.encode(block.executed_tx(i as u32)),
                        "result": exec_tx_result_json(&block.tx_result(i as u32)),
                    }}}),
                    ev,
                ));
            }
        }
    }
    out
}
