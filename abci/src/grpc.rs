//! celestia-core's gRPC `BlockAPI` (`tendermint.rpc.grpc.BlockAPI`), served from the driver's
//! block store and the engine's [`LightSource`], plus `commonware.light.v1.LightAPI` with the
//! engine's finality proof per height.
//!
//! celestia-app in standalone mode (`--with-comet=false`) proxies BlockAPI from its own gRPC port
//! (9090) to `config.toml`'s `rpc.grpc_laddr`, so pointing that at this server lets celestia-node
//! bridges connect to the app's port as usual.

use crate::{
    driver::{BlockRecord, Driver},
    light::{self, LightCommit, LightSource},
    proto as pb,
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use std::{
    convert::Infallible,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tendermint_proto::google::protobuf::Timestamp;
use tonic::{
    Status,
    codegen::{Body, BoxFuture, Service, StdError, http},
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
};
use tonic_prost::ProstCodec;
use tracing::{info, warn};

/// How long `SubscribeNewHeights` waits for a height's light proof before announcing it anyway.
const PROOF_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

// ---------------------------------------------------------------------------------------------
// Messages (celestia-core v0.42 proto/tendermint/rpc/grpc/types.proto)
// ---------------------------------------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
pub struct BlockByHashRequest {
    #[prost(bytes = "bytes", tag = "1")]
    pub hash: Bytes,
    #[prost(bool, tag = "2")]
    pub prove: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct BlockByHeightRequest {
    #[prost(int64, tag = "1")]
    pub height: i64,
    #[prost(bool, tag = "2")]
    pub prove: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct HeightRequest {
    #[prost(int64, tag = "1")]
    pub height: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Empty {}

/// `BlockByHeightResponse` and `BlockByHashResponse` (same fields).
#[derive(Clone, PartialEq, prost::Message)]
pub struct BlockPartResponse {
    #[prost(message, optional, tag = "1")]
    pub block_part: Option<pb::types::Part>,
    #[prost(message, optional, tag = "2")]
    pub commit: Option<pb::types::Commit>,
    #[prost(message, optional, tag = "3")]
    pub validator_set: Option<pb::types::ValidatorSet>,
    #[prost(bool, tag = "4")]
    pub is_last: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CommitResponse {
    #[prost(message, optional, tag = "1")]
    pub commit: Option<pb::types::Commit>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ValidatorSetResponse {
    #[prost(message, optional, tag = "1")]
    pub validator_set: Option<pb::types::ValidatorSet>,
    #[prost(int64, tag = "2")]
    pub height: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NewHeightResponse {
    #[prost(int64, tag = "1")]
    pub height: i64,
    #[prost(bytes = "bytes", tag = "2")]
    pub hash: Bytes,
    #[prost(message, optional, tag = "3")]
    pub time: Option<Timestamp>,
    #[prost(bool, tag = "4")]
    pub catching_up: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SyncInfo {
    #[prost(bytes = "bytes", tag = "1")]
    pub latest_block_hash: Bytes,
    #[prost(bytes = "bytes", tag = "2")]
    pub latest_app_hash: Bytes,
    #[prost(int64, tag = "3")]
    pub latest_block_height: i64,
    #[prost(message, optional, tag = "4")]
    pub latest_block_time: Option<Timestamp>,
    #[prost(bytes = "bytes", tag = "5")]
    pub earliest_block_hash: Bytes,
    #[prost(bytes = "bytes", tag = "6")]
    pub earliest_app_hash: Bytes,
    #[prost(int64, tag = "7")]
    pub earliest_block_height: i64,
    #[prost(message, optional, tag = "8")]
    pub earliest_block_time: Option<Timestamp>,
    #[prost(bool, tag = "9")]
    pub catching_up: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ValidatorInfo {
    #[prost(bytes = "bytes", tag = "1")]
    pub address: Bytes,
    #[prost(message, optional, tag = "2")]
    pub pub_key: Option<pb::crypto::PublicKey>,
    #[prost(int64, tag = "3")]
    pub voting_power: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StatusResponse {
    #[prost(message, optional, tag = "1")]
    pub node_info: Option<pb::p2p::DefaultNodeInfo>,
    #[prost(message, optional, tag = "2")]
    pub sync_info: Option<SyncInfo>,
    #[prost(message, optional, tag = "3")]
    pub validator_info: Option<ValidatorInfo>,
}

/// `commonware.light.v1.ProofResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProofResponse {
    #[prost(int64, tag = "1")]
    pub height: i64,
    #[prost(bytes = "bytes", tag = "2")]
    pub proof: Bytes,
}

// ---------------------------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------------------------

/// Server configuration.
#[derive(Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub moniker: String,
    /// Local validator key (reported by `Status`).
    pub validator: Option<[u8; 32]>,
    pub source: LightSource,
}

struct Ctx {
    driver: Driver,
    config: Config,
}

type ResStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

fn not_found(what: impl std::fmt::Display) -> Status {
    Status::not_found(what.to_string())
}

impl Ctx {
    /// The newest height with a light proof (on Multimmit, proofs follow execution by a few
    /// producer blocks): what "latest" means to celestia-node, which must verify what it gets.
    async fn latest_proven(&self) -> Option<i64> {
        let latest = self.driver.latest_block()?.height;
        let earliest = self.driver.earliest_height().unwrap_or(1);
        let mut h = latest;
        while h >= earliest && h > latest - 256 {
            if (self.config.source)(h).await.is_some() {
                return Some(h);
            }
            h -= 1;
        }
        None
    }

    async fn record(&self, height: i64) -> Result<BlockRecord, Status> {
        let height = if height <= 0 {
            self.latest_proven()
                .await
                .ok_or_else(|| not_found("no finalized blocks yet"))?
        } else {
            height
        };
        self.driver
            .block(height)
            .ok_or_else(|| not_found(format!("block {height} not found")))
    }

    async fn light(&self, height: i64) -> Result<LightCommit, Status> {
        (self.config.source)(height)
            .await
            .ok_or_else(|| not_found(format!("no finality data for height {height}")))
    }

    async fn commit_of(&self, r: &BlockRecord) -> Result<pb::types::Commit, Status> {
        let lc = self.light(r.height).await?;
        Ok(light::commit(r.height, &r.hash, r.time_ms, &lc))
    }

    async fn block_parts(&self, r: BlockRecord) -> Result<Vec<BlockPartResponse>, Status> {
        let lc = self.light(r.height).await?;
        let initial = self.driver.genesis().initial_height;
        let (last_commit, prev_app_hash) = if r.height > initial {
            let prev = self.record(r.height - 1).await?;
            (Some(self.commit_of(&prev).await?), prev.app_hash.clone())
        } else {
            (None, Bytes::new())
        };
        let app_version = self
            .driver
            .info()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?
            .app_version;
        let block = light::block(light::HeaderInputs {
            chain_id: self.driver.chain_id(),
            app_version,
            record: &r,
            prev_app_hash,
            light: &lc,
            last_commit,
        });
        let commit = light::commit(r.height, &r.hash, r.time_ms, &lc);
        let proposer = crate::genesis::address(&r.proposer);
        let vals = light::validator_set(&lc.validators, Some(proposer));
        let parts = light::parts(&block);
        let n = parts.len();
        Ok(parts
            .into_iter()
            .enumerate()
            .map(|(i, part)| BlockPartResponse {
                block_part: Some(part),
                commit: (i == 0).then(|| commit.clone()),
                validator_set: (i == 0).then(|| vals.clone()),
                is_last: i + 1 == n,
            })
            .collect())
    }

    async fn status(&self) -> Result<StatusResponse, Status> {
        let d = &self.driver;
        let latest = match self.latest_proven().await {
            Some(h) => d.block(h),
            None => None,
        };
        let earliest = d.earliest_height().and_then(|h| d.block(h));
        let info = d
            .info()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let me = self.config.validator.map(|k| {
            let power = d
                .validators()
                .iter()
                .find(|v| v.public_key == k)
                .map_or(0, |v| v.power);
            ValidatorInfo {
                address: Bytes::copy_from_slice(&crate::genesis::address(&k)),
                pub_key: Some(pb::crypto::PublicKey {
                    sum: Some(pb::crypto::public_key::Sum::Ed25519(k.to_vec())),
                }),
                voting_power: power,
            }
        });
        let ts = |b: &Option<BlockRecord>| b.as_ref().map(|b| light::timestamp(b.time_ms));
        Ok(StatusResponse {
            node_info: Some(pb::p2p::DefaultNodeInfo {
                protocol_version: Some(pb::p2p::ProtocolVersion {
                    p2p: 8,
                    block: light::BLOCK_PROTOCOL,
                    app: info.app_version,
                }),
                default_node_id: String::new(),
                listen_addr: self.config.listen.to_string(),
                network: d.chain_id().to_string(),
                version: "0.38.17".into(),
                channels: Vec::new(),
                moniker: self.config.moniker.clone(),
                other: Some(pb::p2p::DefaultNodeInfoOther {
                    tx_index: "on".into(),
                    rpc_address: String::new(),
                }),
            }),
            sync_info: Some(SyncInfo {
                latest_block_hash: latest.as_ref().map(|b| b.hash.clone()).unwrap_or_default(),
                latest_app_hash: latest
                    .as_ref()
                    .map(|b| b.app_hash.clone())
                    .unwrap_or_default(),
                latest_block_height: latest.as_ref().map_or(0, |b| b.height),
                latest_block_time: ts(&latest),
                earliest_block_hash: earliest
                    .as_ref()
                    .map(|b| b.hash.clone())
                    .unwrap_or_default(),
                earliest_app_hash: earliest
                    .as_ref()
                    .map(|b| b.app_hash.clone())
                    .unwrap_or_default(),
                earliest_block_height: earliest.as_ref().map_or(0, |b| b.height),
                earliest_block_time: ts(&earliest),
                catching_up: false,
            }),
            validator_info: me,
        })
    }

    fn new_heights(&self) -> ResStream<NewHeightResponse> {
        let rx = self.driver.subscribe_blocks();
        let source = self.config.source.clone();
        Box::pin(
            futures_util::stream::unfold((rx, source), |(mut rx, source)| async move {
                loop {
                    match rx.recv().await {
                        Ok(b) => {
                            // Announce a height only once its light proof exists (on Multimmit
                            // proofs follow execution by a few producer blocks), so bridges never
                            // fetch a header they cannot verify.
                            let deadline = tokio::time::Instant::now() + PROOF_WAIT;
                            while source(b.height).await.is_none() {
                                if tokio::time::Instant::now() > deadline {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                            let msg = NewHeightResponse {
                                height: b.height,
                                hash: b.hash.clone(),
                                time: Some(light::timestamp(b.time_ms)),
                                catching_up: false,
                            };
                            return Some((Ok(msg), (rx, source)));
                        }
                        // Slow subscriber: skip ahead (the bridge fetches missed heights).
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                    }
                }
            })
            .boxed(),
        )
    }
}

// ---------------------------------------------------------------------------------------------
// tonic plumbing (hand-written instead of generated: two small services)
// ---------------------------------------------------------------------------------------------

struct Unary<F>(F);

impl<Req, Res, F, Fut> UnaryService<Req> for Unary<F>
where
    F: FnMut(Req) -> Fut,
    Fut: Future<Output = Result<Res, Status>> + Send + 'static,
    Res: Send + 'static,
{
    type Response = Res;
    type Future = BoxFuture<tonic::Response<Res>, Status>;

    fn call(&mut self, request: tonic::Request<Req>) -> Self::Future {
        let fut = (self.0)(request.into_inner());
        Box::pin(async move { fut.await.map(tonic::Response::new) })
    }
}

struct Streaming<F>(F);

impl<Req, Res, F, Fut> ServerStreamingService<Req> for Streaming<F>
where
    F: FnMut(Req) -> Fut,
    Fut: Future<Output = Result<ResStream<Res>, Status>> + Send + 'static,
    Res: Send + 'static,
{
    type Response = Res;
    type ResponseStream = ResStream<Res>;
    type Future = BoxFuture<tonic::Response<ResStream<Res>>, Status>;

    fn call(&mut self, request: tonic::Request<Req>) -> Self::Future {
        let fut = (self.0)(request.into_inner());
        Box::pin(async move { fut.await.map(tonic::Response::new) })
    }
}

type HttpResponse = http::Response<tonic::body::Body>;

fn unary<B, Req, Res, F, Fut>(req: http::Request<B>, f: F) -> BoxFuture<HttpResponse, Infallible>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
    Req: prost::Message + Default + Send + 'static,
    Res: prost::Message + Send + 'static,
    F: FnMut(Req) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Res, Status>> + Send + 'static,
{
    Box::pin(async move {
        let mut grpc = Grpc::new(ProstCodec::<Res, Req>::default());
        Ok(grpc.unary(Unary(f), req).await)
    })
}

fn streaming<B, Req, Res, F, Fut>(
    req: http::Request<B>,
    f: F,
) -> BoxFuture<HttpResponse, Infallible>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
    Req: prost::Message + Default + Send + 'static,
    Res: prost::Message + Send + 'static,
    F: FnMut(Req) -> Fut + Send + 'static,
    Fut: Future<Output = Result<ResStream<Res>, Status>> + Send + 'static,
{
    Box::pin(async move {
        let mut grpc = Grpc::new(ProstCodec::<Res, Req>::default());
        Ok(grpc.server_streaming(Streaming(f), req).await)
    })
}

fn parts_stream(parts: Vec<BlockPartResponse>) -> ResStream<BlockPartResponse> {
    Box::pin(futures_util::stream::iter(parts.into_iter().map(Ok)))
}

#[derive(Clone)]
struct BlockApi(Arc<Ctx>);

impl NamedService for BlockApi {
    const NAME: &'static str = "tendermint.rpc.grpc.BlockAPI";
}

impl<B> Service<http::Request<B>> for BlockApi
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = HttpResponse;
    type Error = Infallible;
    type Future = BoxFuture<HttpResponse, Infallible>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let ctx = self.0.clone();
        match req.uri().path() {
            "/tendermint.rpc.grpc.BlockAPI/BlockByHeight" => {
                streaming(req, move |r: BlockByHeightRequest| {
                    let ctx = ctx.clone();
                    async move {
                        let rec = ctx.record(r.height).await?;
                        Ok(parts_stream(ctx.block_parts(rec).await?))
                    }
                })
            }
            "/tendermint.rpc.grpc.BlockAPI/BlockByHash" => {
                streaming(req, move |r: BlockByHashRequest| {
                    let ctx = ctx.clone();
                    async move {
                        let rec = ctx
                            .driver
                            .store()
                            .block_by_hash(&r.hash)
                            .ok_or_else(|| not_found("block not found"))?;
                        Ok(parts_stream(ctx.block_parts(rec).await?))
                    }
                })
            }
            "/tendermint.rpc.grpc.BlockAPI/Commit" => unary(req, move |r: HeightRequest| {
                let ctx = ctx.clone();
                async move {
                    let rec = ctx.record(r.height).await?;
                    Ok(CommitResponse {
                        commit: Some(ctx.commit_of(&rec).await?),
                    })
                }
            }),
            "/tendermint.rpc.grpc.BlockAPI/ValidatorSet" => unary(req, move |r: HeightRequest| {
                let ctx = ctx.clone();
                async move {
                    let rec = ctx.record(r.height).await?;
                    let lc = ctx.light(rec.height).await?;
                    let proposer = crate::genesis::address(&rec.proposer);
                    Ok(ValidatorSetResponse {
                        validator_set: Some(light::validator_set(&lc.validators, Some(proposer))),
                        height: rec.height,
                    })
                }
            }),
            "/tendermint.rpc.grpc.BlockAPI/Status" => unary(req, move |_: Empty| {
                let ctx = ctx.clone();
                async move { ctx.status().await }
            }),
            "/tendermint.rpc.grpc.BlockAPI/SubscribeNewHeights" => {
                streaming(req, move |_: Empty| {
                    let ctx = ctx.clone();
                    async move { Ok(ctx.new_heights()) }
                })
            }
            path => {
                warn!(path, "unimplemented BlockAPI method");
                Box::pin(async move { Ok(Status::unimplemented(String::new()).into_http()) })
            }
        }
    }
}

#[derive(Clone)]
struct LightApi(Arc<Ctx>);

impl NamedService for LightApi {
    const NAME: &'static str = "commonware.light.v1.LightAPI";
}

impl<B> Service<http::Request<B>> for LightApi
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = HttpResponse;
    type Error = Infallible;
    type Future = BoxFuture<HttpResponse, Infallible>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let ctx = self.0.clone();
        match req.uri().path() {
            "/commonware.light.v1.LightAPI/Proof" => unary(req, move |r: HeightRequest| {
                let ctx = ctx.clone();
                async move {
                    let rec = ctx.record(r.height).await?;
                    Ok(ProofResponse {
                        height: rec.height,
                        proof: ctx.light(rec.height).await?.proof,
                    })
                }
            }),
            _ => Box::pin(async move { Ok(Status::unimplemented(String::new()).into_http()) }),
        }
    }
}

/// Serve BlockAPI and LightAPI until the process exits.
pub async fn serve(driver: Driver, config: Config) -> anyhow::Result<()> {
    let listen = config.listen;
    let ctx = Arc::new(Ctx { driver, config });
    info!(%listen, "celestia-core BlockAPI (gRPC) listening");
    tonic::transport::Server::builder()
        .add_service(BlockApi(ctx.clone()))
        .add_service(LightApi(ctx))
        .serve(listen)
        .await?;
    Ok(())
}
